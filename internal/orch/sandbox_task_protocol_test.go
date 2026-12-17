package orch

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/config"
	"github.com/kuasar-sandbox/orchestrator/internal/configsock"
	"github.com/kuasar-sandbox/orchestrator/internal/nodepath"
	"github.com/kuasar-sandbox/orchestrator/internal/sandboxcfg"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/vswitch"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
)

type blockedRestoreVS struct {
	entered    chan struct{}
	release    chan struct{}
	returned   chan struct{}
	once       sync.Once
	returnOnce sync.Once
	detaches   atomic.Int64
	detached   chan string
}

func newBlockedRestoreVS() *blockedRestoreVS {
	return &blockedRestoreVS{
		entered: make(chan struct{}), release: make(chan struct{}), returned: make(chan struct{}),
		detached: make(chan string, 4),
	}
}

func (v *blockedRestoreVS) Attach(ctx context.Context, _ vswitch.AttachReq) (*vswitch.Port, error) {
	v.once.Do(func() { close(v.entered) })
	select {
	case <-v.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	v.returnOnce.Do(func() { close(v.returned) })
	return &vswitch.Port{Port: "restore-worker-port", FloatingIP: "169.254.1.2", MAC: "02:00:00:00:00:91"}, nil
}

func (v *blockedRestoreVS) Detach(_ context.Context, port string) error {
	v.detaches.Add(1)
	select {
	case v.detached <- port:
	default:
	}
	return nil
}

func (*blockedRestoreVS) TapFD(port string) vswitch.TapFD {
	return vswitch.TapFD{Exec: []string{"true", port}}
}

type canceledRestoreVS struct {
	attaches atomic.Int64
}

func (v *canceledRestoreVS) Attach(ctx context.Context, _ vswitch.AttachReq) (*vswitch.Port, error) {
	v.attaches.Add(1)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &vswitch.Port{Port: "unexpected-port"}, nil
}

func (*canceledRestoreVS) Detach(context.Context, string) error { return nil }
func (*canceledRestoreVS) TapFD(string) vswitch.TapFD           { return vswitch.TapFD{} }

type trackedRestoreVS struct {
	attaches atomic.Int64
	detaches atomic.Int64
}

func (v *trackedRestoreVS) Attach(context.Context, vswitch.AttachReq) (*vswitch.Port, error) {
	v.attaches.Add(1)
	return &vswitch.Port{
		Port: "tracked-restore-port", FloatingIP: "169.254.1.2", MAC: "02:00:00:00:00:92",
	}, nil
}

func (v *trackedRestoreVS) Detach(context.Context, string) error {
	v.detaches.Add(1)
	return nil
}

func (*trackedRestoreVS) TapFD(string) vswitch.TapFD { return vswitch.TapFD{} }

// Observe the consumer-side preparation boundary without adding a production
// test hook or replacing the network ownership fence.
type restoreSummaryObserver struct {
	slog.Handler
	prepared chan struct{}
	once     *sync.Once
}

func (h *restoreSummaryObserver) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == "sandbox task artifact prepared" {
		h.once.Do(func() { close(h.prepared) })
	}
	return h.Handler.Handle(ctx, r)
}

func (h *restoreSummaryObserver) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &restoreSummaryObserver{Handler: h.Handler.WithAttrs(attrs), prepared: h.prepared, once: h.once}
}

func (h *restoreSummaryObserver) WithGroup(name string) slog.Handler {
	return &restoreSummaryObserver{Handler: h.Handler.WithGroup(name), prepared: h.prepared, once: h.once}
}

func TestRestoreCancelAfterSummaryBeforeAttachHasNoNetworkOwnership(t *testing.T) {
	cfg := &config.Config{}
	lc := &countingLauncher{}
	prepared := make(chan struct{})
	observer := &restoreSummaryObserver{Handler: slog.NewTextHandler(io.Discard, nil), prepared: prepared, once: &sync.Once{}}
	o, ctx := newAsyncConnectTestOrchestratorWithLogger(t, cfg, lc, slog.New(observer))
	vs := &canceledRestoreVS{}
	o.vs = vs
	// Hold the existing allocation fence so the worker cannot enter Attach after
	// accepting the task summary.
	o.networkAllocationMu.Lock()
	locked := true
	defer func() {
		if locked {
			o.networkAllocationMu.Unlock()
		}
	}()
	req := createRequestFixture(t, o, "1")
	req.TemplateID = types.TemplateID{
		Profile: types.ProfileBare, Kind: types.KindSnp,
		Ref: "manifest://" + strings.Repeat("1", 64),
	}.String()
	created, err := o.Create(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	attempt := waitForAcceptedPrepare(t, o, created.ID)
	// Publishing the summary does not prove launchArtifactSandbox consumed it:
	// cancellation could otherwise win its select and correctly skip Attach.
	// Wait until that consumer passed the summary branch, while the existing
	// allocation mutex still prevents the network call. Keep the exact one
	// context-rejected Attach and zero retained ownership assertions below.
	select {
	case <-prepared:
	case <-time.After(2 * time.Second):
		t.Fatal("restore worker did not consume the accepted summary")
	}
	attempt.cancel()
	o.networkAllocationMu.Unlock()
	locked = false
	dead := waitForSandbox(t, o, ctx, created.ID, func(sb *types.Sandbox) bool { return sb.State == types.StateDead }, "dead after pre-attach cancel")
	if dead.RunID != "" || dead.VswitchPort != "" {
		t.Fatalf("canceled restore retained ownership: %+v", dead)
	}
	if got := vs.attaches.Load(); got != 1 {
		t.Fatalf("canceled Attach calls = %d, want one context-rejected call", got)
	}
}

func TestRestoreCancelAfterAssignmentBeforeBootstrap(t *testing.T) {
	cfg := &config.Config{}
	assigned := make(chan string, 1)
	gate := make(chan struct{})
	lc := &countingLauncher{assigned: assigned, connectGate: gate}
	o, ctx := newAsyncConnectTestOrchestrator(t, cfg, lc)
	req := createRequestFixture(t, o, "0")
	req.TemplateID = types.TemplateID{
		Profile: types.ProfileBare, Kind: types.KindSnp,
		Ref: "manifest://" + strings.Repeat("0", 64),
	}.String()
	created, err := o.Create(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case sid := <-assigned:
		if sid != created.ID {
			t.Fatalf("assigned sandbox = %q, want %q", sid, created.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("restore runner was not assigned")
	}
	attempt, found := o.launches.Lookup(created.ID)
	if !found || attempt.RunID() == "" {
		t.Fatalf("assigned restore attempt = %+v, found=%t", attempt, found)
	}
	attempt.mu.Lock()
	prepared := attempt.prepare != nil
	attempt.mu.Unlock()
	if prepared {
		t.Fatal("task prepared snapshot before the bootstrap gate opened")
	}
	if killed, err := o.Kill(ctx, created.ID, req.APIKey); err != nil || !killed {
		t.Fatalf("Kill = %t, %v", killed, err)
	}
	close(gate)
	waitForSandboxAbsent(t, o, ctx, created.ID, "delete after canceled restore bootstrap")
}

func TestRestoreCancelAfterAttachBeforeCASDetachesOwnedPort(t *testing.T) {
	cfg := &config.Config{}
	lc := &countingLauncher{}
	o, ctx := newAsyncConnectTestOrchestrator(t, cfg, lc)
	vs := newBlockedRestoreVS()
	o.vs = vs
	req := createRequestFixture(t, o, "2")
	req.TemplateID = types.TemplateID{
		Profile: types.ProfileBare, Kind: types.KindSnp,
		Ref: "manifest://" + strings.Repeat("2", 64),
	}.String()
	created, err := o.Create(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-vs.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("restore did not reach network attach")
	}
	// Keep the worker between a successful Attach return and its exact-run CAS.
	unlock := o.lifecycle.Lock(created.ID)
	close(vs.release)
	select {
	case <-vs.returned:
	case <-time.After(time.Second):
		unlock()
		t.Fatal("network Attach did not return")
	}
	attempt, found := o.launches.Lookup(created.ID)
	if !found {
		unlock()
		t.Fatal("restore attempt disappeared before cancellation")
	}
	attempt.cancel()
	unlock()
	dead := waitForSandbox(t, o, ctx, created.ID, func(sb *types.Sandbox) bool { return sb.State == types.StateDead }, "dead after pre-CAS cancel")
	if dead.RunID != "" || dead.VswitchPort != "" {
		t.Fatalf("canceled restore retained ownership: %+v", dead)
	}
	if got := vs.detaches.Load(); got != 1 {
		t.Fatalf("attached worker port detaches = %d, want 1", got)
	}
}

func TestRestoreTaskExitAfterFinalResponseRollsBackCommittedResources(t *testing.T) {
	cfg := &config.Config{}
	// Empty (non-nil) wire means the fake received its final spec and then
	// exited before exec could emit runtime readiness.
	lc := &countingLauncher{readinessWire: []byte{}}
	o, ctx := newAsyncConnectTestOrchestrator(t, cfg, lc)
	vs := &trackedRestoreVS{}
	o.vs = vs
	req := createRequestFixture(t, o, "3")
	req.TemplateID = types.TemplateID{
		Profile: types.ProfileBare, Kind: types.KindSnp,
		Ref: "manifest://" + strings.Repeat("3", 64),
	}.String()
	created, err := o.Create(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	dead := waitForSandbox(t, o, ctx, created.ID, func(sb *types.Sandbox) bool { return sb.State == types.StateDead }, "dead after post-final task exit")
	if dead.RunID != "" || dead.VswitchPort != "" {
		t.Fatalf("post-final task exit retained ownership: %+v", dead)
	}
	if vs.attaches.Load() != 1 || vs.detaches.Load() != 1 || lc.stops.Load() == 0 {
		t.Fatalf("post-final cleanup attaches=%d detaches=%d stops=%d", vs.attaches.Load(), vs.detaches.Load(), lc.stops.Load())
	}
}

func waitForAcceptedPrepare(t *testing.T, o *Orchestrator, sid string) *launchAttempt {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if attempt, found := o.launches.Lookup(sid); found {
			attempt.mu.Lock()
			accepted := attempt.prepare != nil
			attempt.mu.Unlock()
			if accepted {
				return attempt
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("artifact prepare summary was not accepted")
	return nil
}

func TestRestoreExactRunNetworkCASMissDetachesUncommittedPort(t *testing.T) {
	cfg := &config.Config{}
	lc := &countingLauncher{}
	o, ctx := newAsyncConnectTestOrchestrator(t, cfg, lc)
	vs := newBlockedRestoreVS()
	o.vs = vs
	req := createRequestFixture(t, o, "4")
	req.TemplateID = types.TemplateID{
		Profile: types.ProfileBare, Kind: types.KindSnp,
		Ref: "manifest://" + strings.Repeat("4", 64),
	}.String()
	created, err := o.Create(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-vs.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("restore did not reach network attach")
	}
	bound := waitForSandbox(t, o, ctx, created.ID, func(sb *types.Sandbox) bool { return sb.RunID != "" }, "exact runner binding")
	foreign := store.StartingResources{VswitchPort: "foreign-port", FloatingIP: "192.0.2.99", InnerIP: "169.254.1.1/31", PortMAC: "02:00:00:00:00:99"}
	changed, err := o.st.SetStartingResourcesForRun(ctx, created.ID, bound.RunID, foreign)
	if err != nil || !changed {
		t.Fatalf("install competing exact-run ownership = %t, %v", changed, err)
	}
	close(vs.release)
	dead := waitForSandbox(t, o, ctx, created.ID, func(sb *types.Sandbox) bool { return sb.State == types.StateDead }, "dead after network CAS miss")
	if dead.RunID != "" || dead.VswitchPort != "" {
		t.Fatalf("rollback retained ownership: %+v", dead)
	}
	for index, want := range []string{"restore-worker-port", "foreign-port"} {
		select {
		case port := <-vs.detached:
			if port != want {
				t.Fatalf("detach %d port = %q, want %q", index+1, port, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("detach %d for %q did not occur", index+1, want)
		}
	}
	if got := vs.detaches.Load(); got != 2 {
		t.Fatalf("network detaches = %d, want worker plus durable competing port", got)
	}
}

func TestResumeExactRunNetworkCASMissCleansDurablePortBeforePaused(t *testing.T) {
	cfg := &config.Config{}
	lc := &countingLauncher{}
	o, ctx := newAsyncConnectTestOrchestrator(t, cfg, lc)
	vs := newBlockedRestoreVS()
	o.vs = vs
	sb, _ := launchTestSandbox(t, cfg, types.ProfileBare, "resume-network-cas")
	sb.State = types.StatePaused
	sb.LaunchMode = ""
	sb.ResumeSource = types.ResumeSource{SandboxRef: "manifest://eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
		Kind: types.ResumeSourceSnapshot,
		Ref:  "manifest://" + strings.Repeat("6", 64),
	}
	if err := o.st.Put(ctx, sb); err != nil {
		t.Fatal(err)
	}

	_, attempt, err := o.ensureResumeAccepted(ctx, sb.ID, nil, types.ResumeRequest{
		Trigger: types.ResumeTriggerConnect,
		Mode:    types.ResumeAuto,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-vs.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("resume did not reach network attach")
	}
	bound := waitForSandbox(t, o, ctx, sb.ID, func(current *types.Sandbox) bool {
		return current.State == types.StateStarting && current.RunID != ""
	}, "resume exact runner binding")
	foreign := store.StartingResources{
		VswitchPort: "resume-foreign-port", FloatingIP: "192.0.2.98",
		InnerIP: "169.254.1.1/31", PortMAC: "02:00:00:00:00:98",
	}
	changed, err := o.st.SetStartingResourcesForRun(ctx, sb.ID, bound.RunID, foreign)
	if err != nil || !changed {
		t.Fatalf("install competing resume ownership = %t, %v", changed, err)
	}
	close(vs.release)
	if err := attempt.wait(ctx); !errors.Is(err, errLaunchOwnershipLost) {
		t.Fatalf("resume result = %v, want ownership loss", err)
	}
	paused := waitForSandbox(t, o, ctx, sb.ID, func(current *types.Sandbox) bool {
		return current.State == types.StatePaused
	}, "paused after resume network CAS miss")
	if paused.RunID != "" || paused.VswitchPort != "" || paused.RunDir != "" ||
		paused.EnvdUDS != "" || paused.CiUDS != "" || paused.BaseDir != sb.BaseDir ||
		paused.ResumeSource != sb.ResumeSource {
		t.Fatalf("resume rollback ownership = %+v", paused)
	}
	for index, want := range []string{"restore-worker-port", "resume-foreign-port"} {
		select {
		case port := <-vs.detached:
			if port != want {
				t.Fatalf("detach %d port = %q, want %q", index+1, port, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("detach %d for %q did not occur", index+1, want)
		}
	}
	if got := vs.detaches.Load(); got != 2 {
		t.Fatalf("network detaches = %d, want worker plus durable competing port", got)
	}
}

func TestRestoreYAMLFailureAfterNetworkCommitRollsBackExactOwnership(t *testing.T) {
	cfg := &config.Config{}
	lc := &countingLauncher{}
	o, ctx := newAsyncConnectTestOrchestrator(t, cfg, lc)
	vs := newBlockedRestoreVS()
	o.vs = vs
	req := createRequestFixture(t, o, "5")
	req.TemplateID = types.TemplateID{
		Profile: types.ProfileBare, Kind: types.KindSnp,
		Ref: "manifest://" + strings.Repeat("5", 64),
	}.String()
	created, err := o.Create(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-vs.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("restore did not reach network attach")
	}
	// A directory at the exact YAML pathname makes the post-CAS config write
	// fail deterministically without changing production code.
	if err := os.MkdirAll(o.sandboxConfigPath(created), 0o700); err != nil {
		t.Fatal(err)
	}
	close(vs.release)
	dead := waitForSandbox(t, o, ctx, created.ID, func(sb *types.Sandbox) bool { return sb.State == types.StateDead }, "dead after YAML failure")
	if dead.RunID != "" || dead.VswitchPort != "" {
		t.Fatalf("rollback retained ownership: %+v", dead)
	}
	if got := vs.detaches.Load(); got != 1 {
		t.Fatalf("network detaches = %d, want 1", got)
	}
	assertTerminatedDataRetained(t, created)
}

func TestRestoreInvalidInheritedNetworkFailsClosed(t *testing.T) {
	cfg := &config.Config{}
	lc := &countingLauncher{artifactSummary: &configsock.ArtifactPrepareSummary{
		SchemaVersion:      configsock.ArtifactPrepareSchemaVersion,
		PreparedSourceKind: string(types.ResumeSourceSnapshot),
		Capacity:           configsock.ArtifactCapacity{CPU: 2, Memory: "2GiB"},
		Network:            configsock.ArtifactNetwork{InnerIP: "not-a-cidr"},
		DiskTopology:       validArtifactDiskTopology(),
		ResolutionDigest:   strings.Repeat("a", 64),
		RequiredRefCount:   1,
	}}
	o, ctx := newAsyncConnectTestOrchestrator(t, cfg, lc)
	req := createRequestFixture(t, o, "6")
	req.TemplateID = types.TemplateID{
		Profile: types.ProfileBare, Kind: types.KindSnp,
		Ref: "manifest://" + strings.Repeat("6", 64),
	}.String()
	created, err := o.Create(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	dead := waitForSandbox(t, o, ctx, created.ID, func(sb *types.Sandbox) bool { return sb.State == types.StateDead }, "dead after invalid inherited network")
	if dead.RunID != "" || dead.VswitchPort != "" || dead.LaunchMode != "" {
		t.Fatalf("failed launch retained ownership: %+v", dead)
	}
}

func TestValidateSandboxPrepareSummaryRejectsInvalidNetwork(t *testing.T) {
	summary := configsock.ArtifactPrepareSummary{
		RootSource:         types.ResumeSource{Kind: types.ResumeSourceSnapshot, Ref: "manifest://" + strings.Repeat("a", 64), SandboxRef: "manifest://eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"},
		SchemaVersion:      configsock.ArtifactPrepareSchemaVersion,
		PreparedSourceKind: string(types.ResumeSourceSnapshot),
		Capacity:           configsock.ArtifactCapacity{CPU: 2, Memory: "2GiB"},
		Network:            configsock.ArtifactNetwork{TransitMAC: "not-a-mac"},
		DiskTopology:       validArtifactDiskTopology(),
		ResolutionDigest:   strings.Repeat("a", 64),
		RequiredRefCount:   1,
	}
	_, _, err := validateArtifactPrepareSummary(summary, types.LaunchMemory)
	if err == nil || !strings.Contains(err.Error(), "artifact network summary") {
		t.Fatalf("invalid network error = %v", err)
	}
}

func TestSandboxTaskBootstrapUsesExactRunAndDoesNoArtifactIO(t *testing.T) {
	cfg := &config.Config{ManifestConfig: "manifest.yaml"}
	o := testOrchCfg(t, cfg)
	manifestKey := strings.Repeat("7", 64)
	rootRef := "manifest://" + strings.Repeat("8", 64)
	sb := &types.Sandbox{
		ID: "task-bootstrap", Profile: types.ProfileBare,
		TemplateID: types.TemplateID{Profile: types.ProfileBare, Kind: types.KindSnp, Ref: rootRef}.String(),
		State:      types.StateStarting, RunID: "run-current",
		LaunchMode: types.LaunchMemory,
		RunDir:     filepath.Join(t.TempDir(), "run", "task-bootstrap"), BaseDir: filepath.Join(t.TempDir(), "base", "task-bootstrap"),
		APISecret: deriveTestAPISecret(t, manifestKey), ManifestKey: manifestKey,
	}
	materializeTestSandboxCredentials(t, sb)
	if err := o.st.InsertSandbox(context.Background(), sb); err != nil {
		t.Fatal(err)
	}
	attempt, err := o.launches.Claim(context.Background(), sb.ID, launchCreate)
	if err != nil {
		t.Fatal(err)
	}
	defer o.launches.Finish(attempt, nil)
	attempt.SetRunID(sb.RunID)
	deadline := time.Now().Add(time.Minute)
	attempt.SetDeadline(deadline)

	if _, found, err := o.SandboxTaskAuth(context.Background(), sb.ID, "stale-run"); err != nil || found {
		t.Fatalf("stale auth = %t, %v", found, err)
	}
	auth, found, err := o.SandboxTaskAuth(context.Background(), sb.ID, sb.RunID)
	wantPidfile := nodepath.RunnerPID(o.cfg.Paths.RunRoot, sb.RunID)
	if err != nil || !found || auth.PidFile != wantPidfile {
		t.Fatalf("exact auth = %+v, %t, %v; want pidfile %s", auth, found, err, wantPidfile)
	}
	task, found, err := o.SandboxTaskSpecFor(context.Background(), sb.ID, sb.RunID)
	if err != nil || !found || task.Prepare == nil || task.Final != nil {
		t.Fatalf("task bootstrap = %+v, %t, %v", task, found, err)
	}
	if task.Prepare.RootRef != rootRef || task.Env["MANIFEST_KEY"] != manifestKey || task.Prepare.AbsoluteDeadlineUnixNano != deadline.UnixNano() {
		t.Fatalf("task bootstrap content = %+v", task)
	}

	attempt.SetDeadline(time.Time{})
	task, found, err = o.SandboxTaskSpecFor(context.Background(), sb.ID, sb.RunID)
	if err != nil || !found || task.Prepare.AbsoluteDeadlineUnixNano != 0 {
		t.Fatalf("default bootstrap must follow attempt owner: %+v/%v", task, err)
	}
}

func TestSandboxTaskBootstrapReservesLiveCreateOverrides(t *testing.T) {
	ctx := t.Context()
	o := testOrchCfg(t, &config.Config{})
	key := strings.Repeat("7", 64)
	content := strings.Repeat("x", 32000)
	files, err := json.Marshal([]map[string]string{{"path": "/request", "content": content}})
	if err != nil {
		t.Fatal(err)
	}
	sb := &types.Sandbox{
		ID: "live-override", Profile: types.ProfileBare, State: types.StateStarting, RunID: "run-current", LaunchMode: types.LaunchCold,
		TemplateID:    types.TemplateID{Profile: types.ProfileBare, Kind: types.KindSbx, Ref: "manifest://" + strings.Repeat("a", 64)}.String(),
		Import:        &types.ImportState{Template: true, Original: types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: "live://" + strings.Repeat("a", 42) + "A"}},
		WorkspacePlan: []workspace.Prepared{{Name: "extra", Mounts: []workspace.Mount{{Path: "/extra"}}}},
		Metadata:      map[string]string{sandboxcfg.NsFiles: string(files)}, Env: map[string]string{"PAYLOAD": content},
		RunDir: t.TempDir(), BaseDir: t.TempDir(), APISecret: deriveTestAPISecret(t, key), ManifestKey: key,
	}
	materializeTestSandboxCredentials(t, sb)
	if err = o.st.InsertSandbox(ctx, sb); err != nil {
		t.Fatal(err)
	}
	attempt, err := o.launches.Claim(ctx, sb.ID, launchCreate)
	if err != nil {
		t.Fatal(err)
	}
	defer o.launches.Finish(attempt, nil)
	attempt.SetRunID(sb.RunID)
	task, found, err := o.SandboxTaskSpecFor(ctx, sb.ID, sb.RunID)
	if err != nil || !found || task.Prepare == nil {
		t.Fatal("bootstrap", found, err)
	}
	raw, err := json.Marshal(task.Prepare)
	if err != nil || len(raw) >= len(content) || task.Prepare.SBXCreateOverrideBytes < 2*len(content) {
		t.Fatal("expected only a size estimate for files and environment", len(raw), task.Prepare.SBXCreateOverrideBytes, err)
	}
}

func TestSandboxTaskBootstrapNormalizesRawLocalRoot(t *testing.T) {
	runDir := filepath.Join(t.TempDir(), "run", "local-root")
	got, err := normalizeSandboxTaskRootRef("checkpoint.snapshot", runDir)
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(runDir, "checkpoint.snapshot")
	if got != want {
		t.Fatalf("normalized root = %q, want %q", got, want)
	}
	for _, portable := range []string{
		"manifest://" + strings.Repeat("a", 64),
		"file://relative.snapshot@digest:" + strings.Repeat("b", 64),
	} {
		if got, err := normalizeSandboxTaskRootRef(portable, runDir); err != nil || got != portable {
			t.Fatalf("portable root %q normalized to %q, %v", portable, got, err)
		}
	}
}
