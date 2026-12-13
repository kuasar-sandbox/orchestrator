package orch

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/config"
	"github.com/kuasar-sandbox/orchestrator/internal/launcher"
	"github.com/kuasar-sandbox/orchestrator/internal/nodepath"
	"github.com/kuasar-sandbox/orchestrator/internal/sandboxcfg"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/vswitch"
)

type orderedCleanupLauncher struct {
	stopCalls  atomic.Int32
	resetCalls atomic.Int32
	stopErr    error
	resetErr   error
}

func (*orderedCleanupLauncher) Start(context.Context, string) error { return nil }
func (l *orderedCleanupLauncher) Stop(context.Context, string) error {
	if l.stopCalls.Add(1) == 1 {
		return l.stopErr
	}
	return nil
}
func (l *orderedCleanupLauncher) ResetFailed(context.Context, string) error {
	if l.resetCalls.Add(1) == 1 {
		return l.resetErr
	}
	return nil
}

func (l *orderedCleanupLauncher) List(_ context.Context, unit string) ([]launcher.Unit, error) {
	if l.stopErr != nil && l.stopCalls.Load() == 1 {
		return []launcher.Unit{{Name: unit, ActiveState: "active"}}, nil
	}
	return nil, nil
}
func (*orderedCleanupLauncher) Reload(context.Context) error { return nil }
func (*orderedCleanupLauncher) Close() error                 { return nil }

type transientAcceptedResultLauncher struct {
	orderedCleanupLauncher
	mu       sync.Mutex
	unit     string
	active   bool
	firstErr error
}

func (l *transientAcceptedResultLauncher) Stop(context.Context, string) error {
	if l.stopCalls.Add(1) == 1 {
		return l.firstErr
	}
	l.mu.Lock()
	l.active = false
	l.mu.Unlock()
	return nil
}

func (l *transientAcceptedResultLauncher) List(context.Context, string) ([]launcher.Unit, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.active {
		return nil, nil
	}
	return []launcher.Unit{{Name: l.unit, ActiveState: "active"}}, nil
}

type orderedCleanupVS struct {
	detachCalls atomic.Int32
	detachErr   error
	mu          sync.Mutex
	ports       []string
}

func (*orderedCleanupVS) Attach(context.Context, vswitch.AttachReq) (*vswitch.Port, error) {
	return nil, nil
}
func (v *orderedCleanupVS) Detach(_ context.Context, port string) error {
	v.mu.Lock()
	v.ports = append(v.ports, port)
	v.mu.Unlock()
	if v.detachCalls.Add(1) == 1 {
		return v.detachErr
	}
	return nil
}

func (v *orderedCleanupVS) detachedPorts() []string {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]string(nil), v.ports...)
}
func (*orderedCleanupVS) TapFD(string) vswitch.TapFD { return vswitch.TapFD{} }

type serializedBuildCleanupVS struct {
	detachStarted chan struct{}
	allowDetach   chan struct{}
	attachStarted chan struct{}
}

func (v *serializedBuildCleanupVS) Attach(context.Context, vswitch.AttachReq) (*vswitch.Port, error) {
	close(v.attachStarted)
	return &vswitch.Port{Port: "18"}, nil
}
func (v *serializedBuildCleanupVS) Detach(context.Context, string) error {
	close(v.detachStarted)
	<-v.allowDetach
	return nil
}
func (*serializedBuildCleanupVS) TapFD(string) vswitch.TapFD { return vswitch.TapFD{} }

func TestBuildPortDetachAndDurableClearFenceNewAllocation(t *testing.T) {
	o := testOrch(t)
	vs := &serializedBuildCleanupVS{
		detachStarted: make(chan struct{}),
		allowDetach:   make(chan struct{}),
		attachStarted: make(chan struct{}),
	}
	o.vs = vs
	o.cfg.Paths.RunRoot = t.TempDir()
	o.cfg.Paths.BaseRoot = t.TempDir()
	build := buildReconcileRow(t, "br-00000000-0000-7000-8000-000000000208")
	if err := o.st.PutBuild(context.Background(), build); err != nil {
		t.Fatal(err)
	}

	cleanupDone := make(chan error, 1)
	go func() {
		cleanupDone <- o.cleanupBuildRuntime(build, build.RuntimeVswitchPort, true)
	}()
	<-vs.detachStarted
	attachDone := make(chan error, 1)
	go func() {
		_, err := o.attachNetwork(context.Background(), sandboxcfg.NetworkSpec{InnerIP: "169.254.1.1/31"})
		attachDone <- err
	}()

	select {
	case <-vs.attachStarted:
		t.Fatal("new connector allocation crossed detach-to-durable-clear fence")
	case <-time.After(50 * time.Millisecond):
	}
	close(vs.allowDetach)
	select {
	case err := <-cleanupDone:
		if err != nil {
			t.Fatalf("cleanupBuildRuntime: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("build cleanup did not finish")
	}
	select {
	case <-vs.attachStarted:
	case <-time.After(time.Second):
		t.Fatal("connector allocation did not resume after durable clear")
	}
	stored, err := o.st.GetBuild(context.Background(), build.BuildID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.RuntimeVswitchPort != "" {
		t.Fatalf("new allocation began before runtime ownership cleared: %+v", stored)
	}
	if err := <-attachDone; err != nil {
		t.Fatalf("attachNetwork: %v", err)
	}
}

func TestBuildCleanupDirectoryRetryDoesNotRedetachReleasedPort(t *testing.T) {
	o := testOrch(t)
	o.cfg.Paths.RunRoot = t.TempDir()
	o.cfg.Paths.BaseRoot = t.TempDir()
	vs := &orderedCleanupVS{}
	o.vs = vs
	o.lc = &orderedCleanupLauncher{}
	build := buildReconcileRow(t, "br-00000000-0000-7000-8000-000000000218")
	port := build.RuntimeVswitchPort
	if err := o.st.PutBuild(context.Background(), build); err != nil {
		t.Fatal(err)
	}
	runDir := nodepath.BuildRunDir(o.cfg.Paths.RunRoot, build.BuildID)
	baseDir := nodepath.BuildBaseDir(o.cfg.Paths.BaseRoot, build.BuildID)
	for _, path := range []string{runDir, baseDir} {
		if err := os.MkdirAll(path, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	runNodeFile := filepath.Join(o.cfg.Paths.RunRoot, "node.sock")
	baseNodeFile := filepath.Join(o.cfg.Paths.BaseRoot, "node.db")
	for _, path := range []string{runNodeFile, baseNodeFile} {
		if err := os.WriteFile(path, []byte("node-level"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	removeErr := errors.New("injected BuildRunDir removal failure")
	var removeCalls atomic.Int32
	o.removeBuildRunDir = func(path string) error {
		if path != runDir {
			t.Fatalf("remove run path = %q, want %q", path, runDir)
		}
		if removeCalls.Add(1) == 1 {
			return removeErr
		}
		return os.RemoveAll(path)
	}

	progress, err := o.cleanupBuildRuntimeProgress(build, build.RuntimeVswitchPort, true)
	if !errors.Is(err, removeErr) {
		t.Fatalf("first cleanup error=%v, want BuildRunDir failure", err)
	}
	if progress.port != "" || progress.persisted {
		t.Fatalf("first cleanup progress=%+v, want only directory pending", progress)
	}
	if got := vs.detachCalls.Load(); got != 1 {
		t.Fatalf("first cleanup detach calls=%d, want 1", got)
	}
	if _, fenced := o.detachedPortsPending[port]; fenced {
		t.Fatal("durably cleared port remained fenced")
	}

	_, retryErr := o.retryBuildCleanup(context.Background(), build, &buildCleanupPendingError{
		cleanup: err, port: progress.port, persisted: progress.persisted,
	})
	if retryErr != nil {
		t.Fatalf("retry cleanup: %v", retryErr)
	}
	if got := vs.detachCalls.Load(); got != 1 {
		t.Fatalf("directory-only retry detached released port: calls=%d", got)
	}
	if got := removeCalls.Load(); got != 2 {
		t.Fatalf("BuildRunDir removal calls=%d, want failure plus retry", got)
	}
	for _, path := range []string{runDir, baseDir} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("Build cleanup retained %s: %v", path, err)
		}
	}
	for _, path := range []string{runNodeFile, baseNodeFile} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("Build cleanup removed node-level file %s: %v", path, err)
		}
	}
}

func TestBuildBaseDirFailureRetainsExecutionClaimUntilRetry(t *testing.T) {
	o := testOrch(t)
	o.cfg.Paths.RunRoot = t.TempDir()
	o.cfg.Paths.BaseRoot = t.TempDir()
	vs := &orderedCleanupVS{}
	o.vs = vs
	o.lc = &orderedCleanupLauncher{}
	build := buildReconcileRow(t, "br-00000000-0000-7000-8000-000000000219")
	if err := o.st.PutBuild(context.Background(), build); err != nil {
		t.Fatal(err)
	}
	runDir := nodepath.BuildRunDir(o.cfg.Paths.RunRoot, build.BuildID)
	baseDir := nodepath.BuildBaseDir(o.cfg.Paths.BaseRoot, build.BuildID)
	for _, path := range []string{runDir, baseDir} {
		if err := os.MkdirAll(path, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	checkpoint := filepath.Join(baseDir, "checkpoint", strings.Repeat("a", 64)+".snapshot")
	if err := os.MkdirAll(filepath.Dir(checkpoint), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(checkpoint, []byte("stage input survives until terminal cleanup"), 0600); err != nil {
		t.Fatal(err)
	}
	baseErr := errors.New("injected BuildBaseDir removal failure")
	var calls atomic.Int32
	o.removeBuildBaseDir = func(path string) error {
		if path != baseDir {
			t.Fatalf("remove base path = %q, want %q", path, baseDir)
		}
		if calls.Add(1) == 1 {
			return baseErr
		}
		return os.RemoveAll(path)
	}

	progress, err := o.cleanupBuildRuntimeProgress(build, build.RuntimeVswitchPort, true)
	if !errors.Is(err, baseErr) || progress.port != "" || progress.persisted {
		t.Fatalf("first BaseDir cleanup = %+v, %v", progress, err)
	}
	stored, getErr := o.st.GetBuild(context.Background(), build.BuildID)
	if getErr != nil || stored == nil || !stored.ExecutionClaimed || stored.Status != types.BuildBuilding {
		t.Fatalf("BaseDir failure released execution claim: %+v, %v", stored, getErr)
	}
	if _, err := os.Stat(runDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("completed BuildRunDir cleanup = %v", err)
	}
	if _, err := os.Stat(baseDir); err != nil {
		t.Fatalf("failed BuildBaseDir cleanup lost retry owner: %v", err)
	}

	if _, err := os.Stat(checkpoint); err != nil {
		t.Fatal("failed BuildBaseDir cleanup removed stage input", err)
	}
	_, retryErr := o.retryBuildCleanup(context.Background(), build, &buildCleanupPendingError{
		cleanup: err, port: progress.port, persisted: progress.persisted,
	})
	if retryErr != nil {
		t.Fatalf("retry BuildBaseDir cleanup: %v", retryErr)
	}
	o.completeBuild(context.Background(), build, &buildResult{
		Target:   types.BuildTarget{Kind: types.BuildTargetImage},
		ImageRef: "manifest://" + strings.Repeat("e", 64),
	}, nil)
	stored, getErr = o.st.GetBuild(context.Background(), build.BuildID)
	if getErr != nil || stored == nil || stored.ExecutionClaimed || stored.Status != types.BuildReady {
		t.Fatalf("terminal Build after BaseDir retry = %+v, %v", stored, getErr)
	}
	if _, err := os.Stat(baseDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("BuildBaseDir retry retained directory: %v", err)
	}
}

func TestCompleteBuildRetriesTransientCleanupWithoutRestart(t *testing.T) {
	o := testOrch(t)
	o.cfg.Paths.RunRoot = t.TempDir()
	o.cfg.Paths.BaseRoot = t.TempDir()
	detachErr := errors.New("injected transient build detach failure")
	vs := &orderedCleanupVS{detachErr: detachErr}
	o.vs = vs
	o.lc = &orderedCleanupLauncher{}
	build := buildReconcileRow(t, "br-00000000-0000-7000-8000-000000000209")
	build.BuildID = "cleanup-retry-without-restart"
	runDir := nodepath.BuildRunDir(o.cfg.Paths.RunRoot, build.BuildID)
	baseDir := nodepath.BuildBaseDir(o.cfg.Paths.BaseRoot, build.BuildID)
	if err := os.MkdirAll(runDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(baseDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := o.st.PutBuild(context.Background(), build); err != nil {
		t.Fatal(err)
	}

	o.completeBuild(context.Background(), build, &buildResult{
		Target:   types.BuildTarget{Kind: types.BuildTargetImage},
		ImageRef: "manifest://" + strings.Repeat("d", 64),
	}, &buildCleanupPendingError{cleanup: errors.New("initial cleanup attempt failed")})

	stored, err := o.st.GetBuild(context.Background(), build.BuildID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status != types.BuildReady || stored.ExecutionClaimed || stored.RuntimeVswitchPort != "" {
		t.Fatalf("cleanup retry did not converge terminal ownership: %+v", stored)
	}
	if got := vs.detachCalls.Load(); got != 2 {
		t.Fatalf("detach attempts = %d, want transient failure plus retry", got)
	}
	for _, path := range []string{runDir, baseDir} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("cleanup retry retained %s: %v", path, err)
		}
	}
}

func TestAcceptedBuildResultSurvivesTransientFenceFailure(t *testing.T) {
	o := testOrch(t)
	o.cfg.Paths.RunRoot = t.TempDir()
	o.cfg.Paths.BaseRoot = t.TempDir()
	runID := "br-00000000-0000-7000-8000-000000000215"
	unit := instanceUnit(o.cfg.Units.BuilderPoolConfigs()[0].Unit, runID)
	stopErr := errors.New("injected transient accepted-result stop failure")
	lc := &transientAcceptedResultLauncher{unit: unit, active: true, firstErr: stopErr}
	o.lc = lc
	o.vs = &orderedCleanupVS{}
	build := buildReconcileRow(t, runID)
	build.BuildID = "accepted-result-cleanup-retry"
	if err := o.st.PutBuild(context.Background(), build); err != nil {
		t.Fatal(err)
	}

	want := buildResult{
		Target:   types.BuildTarget{Kind: types.BuildTargetImage},
		ImageRef: "manifest://" + strings.Repeat("f", 64),
	}
	accepted, err := o.fenceAcceptedBuildResultWithin(unit, want, time.Millisecond)
	var pending *buildCleanupPendingError
	if accepted == nil || *accepted != want || !errors.As(err, &pending) || pending.cause != nil || !errors.Is(err, stopErr) {
		t.Fatalf("initial accepted-result fence = %+v, %v", accepted, err)
	}

	// This is the same ownership enrichment runBuildUnit's defer performs.
	err = retainBuildCleanup(err, nil, build.RuntimeVswitchPort, true)
	o.completeBuild(context.Background(), build, accepted, err)

	stored, err := o.st.GetBuild(context.Background(), build.BuildID)
	if err != nil {
		t.Fatal(err)
	}
	wantPersistID := types.TemplateID{Profile: build.Profile, Kind: types.KindImg, Ref: want.ImageRef}.String()
	if stored.Status != types.BuildReady || stored.PersistID != wantPersistID || stored.ExecutionClaimed {
		t.Fatalf("accepted result lost across cleanup retry: %+v", stored)
	}
	if got := lc.stopCalls.Load(); got != 2 {
		t.Fatalf("stop attempts = %d, want initial failure plus cleanup retry", got)
	}
}

func TestRecoveredBuildPreparationFailureRetainsDirectoriesUntilUnitFence(t *testing.T) {
	o := testOrch(t)
	o.cfg.Paths.RunRoot = t.TempDir()
	o.cfg.Paths.BaseRoot = t.TempDir()
	wantFenceErr := errors.New("injected recovered builder stop failure")
	lc := &orderedCleanupLauncher{stopErr: wantFenceErr}
	o.lc = lc
	build := &types.Build{
		BuildID: "recovered-build-fence", Status: types.BuildBuilding,
		RunID: "br-00000000-0000-7000-8000-000000000289", ExecutionClaimed: true,
	}
	build.TemplateID = "transient-" + build.BuildID
	build.APISecret, build.ManifestKey = strings.Repeat("1", 64), strings.Repeat("2", 64)
	if err := o.st.PutBuild(context.Background(), build); err != nil {
		t.Fatal(err)
	}
	runDir := nodepath.BuildRunDir(o.cfg.Paths.RunRoot, build.BuildID)
	baseDir := nodepath.BuildBaseDir(o.cfg.Paths.BaseRoot, build.BuildID)
	for _, path := range []string{runDir, baseDir} {
		if err := os.MkdirAll(path, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	var removeCalls atomic.Int32
	o.removeBuildRunDir = func(path string) error {
		removeCalls.Add(1)
		return os.RemoveAll(path)
	}
	o.removeBuildBaseDir = func(path string) error {
		removeCalls.Add(1)
		return os.RemoveAll(path)
	}
	cause := errors.New("recovered preparation failed")
	unit := instanceUnit(o.cfg.Units.BuilderPoolConfigs()[0].Unit, build.RunID)
	err := o.cleanupRecoveredBuildRuntime(build, cause, unit, "", false)
	var pending *buildCleanupPendingError
	if !errors.As(err, &pending) || !errors.Is(err, wantFenceErr) || !errors.Is(err, cause) {
		t.Fatalf("cleanup error = %v, want retained cause and fence failure", err)
	}
	if removeCalls.Load() != 0 {
		t.Fatalf("directory cleanup crossed failed unit fence: calls=%d", removeCalls.Load())
	}
	for _, path := range []string{runDir, baseDir} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("failed unit fence did not retain %s: %v", path, err)
		}
	}
	if _, retryErr := o.retryBuildCleanup(context.Background(), build, pending); retryErr != nil {
		t.Fatalf("retry cleanup: %v", retryErr)
	}
	if removeCalls.Load() != 2 {
		t.Fatalf("retry directory cleanup calls=%d, want 2", removeCalls.Load())
	}
}

func TestCompleteBuildRetainsUnpersistedPortAcrossCleanupRetries(t *testing.T) {
	o := testOrch(t)
	o.cfg.Paths.RunRoot = t.TempDir()
	o.cfg.Paths.BaseRoot = t.TempDir()
	vs := &orderedCleanupVS{detachErr: errors.New("injected first detach failure")}
	o.vs = vs
	o.lc = &orderedCleanupLauncher{}
	build := buildReconcileRow(t, "br-00000000-0000-7000-8000-000000000210")
	build.BuildID = "cleanup-retry-unpersisted-port"
	build.RuntimeVswitchPort, build.RuntimeFloatingIP, build.RuntimePortMAC = "", "", ""
	build.RuntimeEnvdAccessToken, build.RuntimePrepareJSON = "", ""
	if err := os.MkdirAll(nodepath.BuildRunDir(o.cfg.Paths.RunRoot, build.BuildID), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := o.st.PutBuild(context.Background(), build); err != nil {
		t.Fatal(err)
	}

	o.completeBuild(context.Background(), build, &buildResult{
		Target:   types.BuildTarget{Kind: types.BuildTargetImage},
		ImageRef: "manifest://" + strings.Repeat("e", 64),
	}, &buildCleanupPendingError{
		cleanup: errors.New("ownership persistence and initial detach failed"),
		port:    "local-port-21",
	})

	stored, err := o.st.GetBuild(context.Background(), build.BuildID)
	if err != nil || stored.Status != types.BuildReady || stored.ExecutionClaimed {
		t.Fatalf("cleanup retry terminal build = %+v, err=%v", stored, err)
	}
	if got := vs.detachedPorts(); len(got) != 2 || got[0] != "local-port-21" || got[1] != "local-port-21" {
		t.Fatalf("cleanup retries lost local port ownership: %v", got)
	}
}

func TestRecoveredBuildRetainsUnpersistedPortAcrossCleanupRetries(t *testing.T) {
	o := testOrch(t)
	o.cfg.Paths.RunRoot = t.TempDir()
	o.cfg.Paths.BaseRoot = t.TempDir()
	vs := &orderedCleanupVS{detachErr: errors.New("injected first recovered detach failure")}
	o.vs = vs
	o.lc = &orderedCleanupLauncher{}
	build := buildReconcileRow(t, "br-00000000-0000-7000-8000-000000000211")
	build.BuildID = "recovered-cleanup-retry-unpersisted-port"
	build.RuntimeVswitchPort, build.RuntimeFloatingIP, build.RuntimePortMAC = "", "", ""
	build.RuntimeEnvdAccessToken, build.RuntimePrepareJSON = "", ""
	if err := os.MkdirAll(nodepath.BuildRunDir(o.cfg.Paths.RunRoot, build.BuildID), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := o.st.PutBuild(context.Background(), build); err != nil {
		t.Fatal(err)
	}

	runErr := o.cleanupRecoveredBuildRuntime(
		build, errors.New("runtime preparation was not committed"), instanceUnit(o.cfg.Units.BuilderPoolConfigs()[0].Unit, build.RunID),
		"recovered-local-port-22", false,
	)
	var pending *buildCleanupPendingError
	if !errors.As(runErr, &pending) || pending.port != "recovered-local-port-22" || pending.persisted {
		t.Fatalf("recovered cleanup progress = %#v, %v", pending, runErr)
	}
	o.completeBuild(context.Background(), build, nil, runErr)

	stored, err := o.st.GetBuild(context.Background(), build.BuildID)
	if err != nil || stored.Status != types.BuildError || stored.ExecutionClaimed {
		t.Fatalf("recovered cleanup retry terminal build = %+v, %v", stored, err)
	}
	if got := vs.detachedPorts(); len(got) != 2 || got[0] != "recovered-local-port-22" || got[1] != "recovered-local-port-22" {
		t.Fatalf("recovered cleanup retries lost local port ownership: %v", got)
	}
}

func TestLaunchCleanupRetriesInOwnershipOrder(t *testing.T) {
	stopErr := errors.New("injected stop failure")
	resetErr := errors.New("injected reset failure")
	detachErr := errors.New("injected detach failure")
	lc := &orderedCleanupLauncher{stopErr: stopErr, resetErr: resetErr}
	vs := &orderedCleanupVS{detachErr: detachErr}
	cfg := &config.Config{}
	cfg.Units.Runner = "sandbox-runner@.service"
	cfg.Paths.RunRoot, cfg.Paths.BaseRoot = t.TempDir(), t.TempDir()
	o := testOrchCfg(t, cfg)
	o.lc, o.vs = lc, vs
	sb, _ := launchTestSandbox(t, cfg, types.ProfileBare, "ordered-cleanup")
	sb.RunID = "sr-00000000-0000-7000-8000-000000000001"
	sb.VswitchPort = "ordered-port"
	if err := o.st.InsertSandbox(t.Context(), sb); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{sb.RunDir, sb.BaseDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	o.runs.restore(sb.RunID, instanceUnit(cfg.Units.Runner, sb.RunID))
	attempt := &launchAttempt{sid: sb.ID, kind: launchCreate, runID: sb.RunID}

	if err := o.stepLaunchCleanup(context.Background(), attempt, sb, true); !errors.Is(err, stopErr) {
		t.Fatalf("first cleanup error = %v, want stop failure", err)
	}
	if lc.resetCalls.Load() != 0 || vs.detachCalls.Load() != 0 {
		t.Fatalf("cleanup advanced past failed Stop: reset=%d detach=%d", lc.resetCalls.Load(), vs.detachCalls.Load())
	}
	assertCleanupDirsExist(t, sb)

	if err := o.stepLaunchCleanup(context.Background(), attempt, sb, true); !errors.Is(err, resetErr) {
		t.Fatalf("second cleanup error = %v, want reset failure", err)
	}
	if vs.detachCalls.Load() != 0 {
		t.Fatalf("cleanup advanced past failed Reset: detach=%d", vs.detachCalls.Load())
	}
	assertCleanupDirsExist(t, sb)

	if err := o.stepLaunchCleanup(context.Background(), attempt, sb, true); !errors.Is(err, detachErr) {
		t.Fatalf("third cleanup error = %v, want detach failure", err)
	}
	if _, pending := o.detachedPortsPending[sb.VswitchPort]; !pending {
		t.Fatal("uncertain Detach left a reusable port before retry")
	}
	assertCleanupDirsExist(t, sb)

	if err := o.stepLaunchCleanup(context.Background(), attempt, sb, true); err != nil {
		t.Fatalf("final cleanup: %v", err)
	}
	assertTerminatedDataRetained(t, sb)
	if len(o.detachedPortsPending) != 0 || sb.VswitchPort != "" {
		t.Fatal("successful retry retained network ownership")
	}
	if lc.stopCalls.Load() != 2 || lc.resetCalls.Load() != 2 || vs.detachCalls.Load() != 2 {
		t.Fatalf("cleanup calls stop=%d reset=%d detach=%d, want two each",
			lc.stopCalls.Load(), lc.resetCalls.Load(), vs.detachCalls.Load())
	}
}

func TestReconcileCleanupStopsBeforeLaterOwnership(t *testing.T) {
	stopErr := errors.New("injected reconcile stop failure")
	lc := &orderedCleanupLauncher{stopErr: stopErr}
	vs := &orderedCleanupVS{}
	cfg := &config.Config{}
	cfg.Units.Runner = "sandbox-runner@.service"
	o := &Orchestrator{cfg: cfg, lc: lc, vs: vs}

	root := t.TempDir()
	cfg.Paths.RunRoot = filepath.Join(root, "run-root")
	cfg.Paths.BaseRoot = filepath.Join(root, "base-root")
	sb := &types.Sandbox{
		ID: "reconcile-ordered-cleanup", RunID: "sr-00000000-0000-7000-8000-000000000002",
		VswitchPort: "reconcile-ordered-port",
		RunDir:      nodepath.SandboxRunDir(cfg.Paths.RunRoot, "reconcile-ordered-cleanup"),
		BaseDir:     nodepath.SandboxBaseDir(cfg.Paths.BaseRoot, "reconcile-ordered-cleanup"),
	}
	for _, dir := range []string{sb.RunDir, sb.BaseDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	o.runs.restore(sb.RunID, instanceUnit(cfg.Units.Runner, sb.RunID))
	if err := o.teardownPersistedOwnership(context.Background(), sb, false); !errors.Is(err, stopErr) {
		t.Fatalf("reconcile cleanup error = %v, want stop failure", err)
	}
	if lc.resetCalls.Load() != 0 || vs.detachCalls.Load() != 0 {
		t.Fatalf("reconcile cleanup advanced past failed Stop: reset=%d detach=%d",
			lc.resetCalls.Load(), vs.detachCalls.Load())
	}
	if _, err := os.Stat(sb.RunDir); err != nil {
		t.Fatalf("reconcile cleanup removed run dir before ownership release: %v", err)
	}
}

func assertCleanupDirsExist(t *testing.T, sb *types.Sandbox) {
	t.Helper()
	for _, dir := range []string{sb.RunDir, sb.BaseDir} {
		if _, err := os.Stat(dir); err != nil {
			t.Fatalf("cleanup removed %s before ownership release: %v", dir, err)
		}
	}
}
