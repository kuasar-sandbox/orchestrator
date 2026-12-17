package orch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/configresolve"
	"github.com/kuasar-sandbox/orchestrator/internal/configsock"
	"github.com/kuasar-sandbox/orchestrator/internal/launcher"
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"github.com/kuasar-sandbox/orchestrator/internal/livewire"
	"github.com/kuasar-sandbox/orchestrator/internal/migrationtoken"
	"github.com/kuasar-sandbox/orchestrator/internal/nodepath"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/taskartifact"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	"github.com/kuasar-sandbox/orchestrator/internal/workspacedisk"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	diskctl "github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

// Exercise the actual launcher and publisher without installing a template on
// the test machine. Each transient unit has a fresh session ID.
type transientPublisher struct {
	*launcher.Systemd
	binary string
}

func (u *transientPublisher) Start(ctx context.Context, unit string) error {
	id := strings.TrimSuffix(strings.TrimPrefix(unit, "sandbox-live-publish@"), ".service")
	return exec.CommandContext(ctx, "systemd-run", "--quiet", "--collect", "--service-type=exec", "--unit="+unit, "/bin/sh", "-c", livePublisherExec, "publisher", u.binary, "serve-live", id).Run()
}

func TestManagedLiveSystemd(t *testing.T) {
	binaries := os.Getenv("KUASAR_LIVE_E2E_BIN")
	if binaries == "" {
		t.Skip("requires built node-ctl and sandbox-ctl and a local systemd manager")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	o, sb, apiKey := runningWorkspaceFixture(t)
	ctl := filepath.Join(binaries, "node-ctl")
	o.SetExecutables(configresolve.ExecutablesForNodeCtl(ctl))
	// Only the conductor and its planning helper run in this directory.
	// The transient publisher has its own systemd working directory.
	t.Chdir(t.TempDir())
	o.cfg.ManifestConfig = "manifest.yaml"
	if err := os.WriteFile(o.cfg.ManifestConfig, []byte("chunker: {mode: fixed, fixed: {size: 4KiB}}\ncrypto: {chunk: aes, manifest: aes}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	system, err := launcher.NewSystemd(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer system.Close()
	o.lc = &transientPublisher{system, ctl}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := &o.cfg.Checkpoint.LiveListen
	cfg.Enabled, cfg.Addr, cfg.AdvertisedAddr = true, listener.Addr().String(), listener.Addr().String()
	listener.Close()
	cfg.Defaults()
	stop, err := o.StartLiveService(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { stop() }()
	dir := filepath.Join(sb.BaseDir, "checkpoint")
	if err = os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	sink := snapshot.NewFileSink(dir, "owner", nil, false, nil)
	defer sink.Close()
	data := bytes.Repeat([]byte{0x51}, 8192)
	base, _, err := sink.AbsorbOverlay(ctx, bytes.NewReader(data), nil)
	if err != nil {
		t.Fatal(err)
	}
	key := strings.Repeat("a", 64)
	mounts := []rtconfig.MountConfig{{Type: "disk", Source: "work", Target: "/data", Subpath: "project"}, {Type: "disk", Source: "work", Target: "/output", Subpath: "out"}, {Type: "disk", Source: "reserved", Target: "/reserved"}}
	declarations := `[{"name":"work","mounts":[{"path":"/data","subpath":"project"},{"path":"/output","subpath":"out"}]},{"name":"reserved","mounts":[{"path":"/reserved"}]},{"name":"orphan","mounts":[{"path":"/stale"}],"disk":{"migrationToken":"ignored"}}]`
	portable := rtconfig.PortableSandboxConfig{
		Version: 2, Resources: rtconfig.PortableResourcesConfig{Capacity: rtconfig.CapacityConfig{CPU: 1, Memory: "1GiB"}, Allocatable: rtconfig.AllocatableConfig{CPU: 1, Memory: "1GiB"}},
		Boot:   rtconfig.PortableBootConfig{Kernel: "file://kernel@digest:" + key, Runtime: "file://runtime@digest:" + key, Root: rtconfig.PortableRootConfig{Base: "self"}, Disks: []rtconfig.PortableDiskConfig{{Name: "work", PureBlock: true, PortableRootConfig: rtconfig.PortableRootConfig{Base: base}}, {Name: "reserved", Slot: &rtconfig.DiskSlotConfig{}}}},
		Launch: rtconfig.PortableLaunchConfig{Workdir: "/", Restart: "never"}, Mounts: mounts, Metadata: map[string]string{workspace.Namespace: declarations},
	}
	raw, err := rtconfig.MarshalPortableSandboxConfig(&portable)
	if err != nil {
		t.Fatal(err)
	}
	e, err := sandboxfile.BuildSource(sparse.Dense(bytes.NewReader(data), uint64(len(data))), nil, raw)
	if err != nil {
		t.Fatal(err)
	}
	ref, path, err := sink.AbsorbSandbox(ctx, e)
	if err != nil {
		t.Fatal(err)
	}
	if err = sink.CommitSandbox(ctx, ref, path); err != nil {
		t.Fatal(err)
	}
	sb.State = types.StatePausing
	if err = o.st.Put(ctx, sb); err != nil {
		t.Fatal(err)
	}
	source := types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: ref}
	if ok, err := o.st.CommitPaused(ctx, sb.ID, sb.RunID, source, "same"); !ok || err != nil {
		t.Fatal(ok, err)
	}
	opts := api.LiveExportOptions{CheckpointID: "same", Disk: "work", MaxSessions: 1, TTL: time.Minute}
	value, err := o.PublishCheckpoint(ctx, apiKey, sb.ID, opts)
	if err != nil {
		t.Fatal("publish disk", err)
	}
	disk := value.(types.LiveWorkspaceResult)
	mat := migrationtoken.KeyMaterial{APISecret: sb.APISecret, ManifestKey: sb.ManifestKey}
	d, origin, err := migrationtoken.OpenAnyWorkspace(ctx, mat, disk.Result)
	if err != nil {
		t.Fatal(err)
	}
	opts.Disk, opts.TTL = "", 0
	whole, err := o.PublishCheckpoint(ctx, apiKey, sb.ID, opts)
	if err != nil {
		t.Fatal("publish whole", err)
	}
	payload, err := migrationtoken.Open(mat, whole.(types.LiveExportResult).Result)
	if err != nil || payload.LiveSource.ExportID != origin.ExportID {
		t.Fatal("different plan", err)
	}
	opts.ToTemplate = true
	v, err := o.PublishCheckpoint(ctx, apiKey, sb.ID, opts)
	if err != nil {
		t.Fatal("template", err)
	}
	tmpl, err := types.ParseTemplateID(v.(types.LiveExportResult).Result)
	if err != nil {
		t.Fatal(err)
	}
	route, _, err := livesource.ParseLocator(tmpl.Ref, false)
	if err != nil || route != origin.Route {
		t.Fatal("template route")
	}
	// Issuing another view of an unchanged published graph is read-only,
	// including when multiple clients request their credentials at once.
	priorPub, err := o.st.LiveByExport(ctx, route.ExportID)
	if err != nil {
		t.Fatal(err)
	}
	for _, query := range []api.LiveExportOptions{opts, {CheckpointID: "same", Disk: "work", MaxSessions: 1}} {
		results := make(chan error, 24)
		start := make(chan struct{})
		for range cap(results) {
			go func() {
				<-start
				_, err := o.PublishCheckpoint(ctx, apiKey, sb.ID, query)
				results <- err
			}()
		}
		close(start)
		for range cap(results) {
			if err := <-results; err != nil {
				t.Error("unchanged reissue", err)
			}
		}
	}
	now, err := o.st.LiveByExport(ctx, route.ExportID)
	if err != nil || now.Revision != priorPub.Revision {
		t.Fatal("reissue changed revision", priorPub.Revision, now.Revision, err)
	}
	if payload.TemplateID != sb.TemplateID {
		t.Fatal("changed ordinary template provenance")
	}
	// A template-derived producer may have outlived its own publisher.
	// Re-exported whole tokens must give C the same template as B issues.
	priorRoute := route
	priorRoute.ExportID, priorRoute.ExpiresAt = "50000000-0000-4000-8000-000000000000", 1
	relay := cloneSandbox(sb)
	relay.TemplateID, err = liveTemplateID(sb.Profile, priorRoute, manifest.RuntimeIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	publication, err := o.st.LiveByExport(ctx, route.ExportID)
	if err != nil {
		t.Fatal(err)
	}
	var frozen frozenLive
	if err := json.Unmarshal(publication.Plan, &frozen); err != nil {
		t.Fatal(err)
	}
	reissued, err := o.issueLive(ctx, relay, frozen, api.LiveExportOptions{}, route, 1)
	if err != nil {
		t.Fatal(err)
	}
	second, err := migrationtoken.Open(mat, reissued.(types.LiveExportResult).Result)
	if err != nil || second.TemplateID != tmpl.String() || second.LiveSource.Route != route {
		t.Fatal("stale Live template on re-export", err)
	}
	if err = o.DeleteCheckpoint(ctx, apiKey, sb.ID, "same"); !errors.Is(err, types.ErrLiveProtected) {
		t.Fatal("not protected", err)
	}
	receiver := migrationOrchestrator(t, t.TempDir(), []byte("runtime"))
	receiver.SetExecutables(configresolve.ExecutablesForNodeCtl(ctl))
	token := whole.(types.LiveExportResult).Result
	pair := store.KeyPair{APISecret: sb.APISecret, ManifestKey: sb.ManifestKey}
	load := func() *types.Sandbox {
		target, err := receiver.importSandboxWithKeyOptions(ctx, pair, token, "", migrationtoken.Expectations{}, nil, 0, api.ImportOptions{}, standaloneMMDSImport{explicit: true})
		if err != nil {
			t.Fatal("import", err)
		}
		return target
	}
	bTarget := load()
	if load().InstanceID != bTarget.InstanceID {
		t.Fatal("repeated import replaced target")
	}
	// Refresh the same paused instance. The older token must not shorten
	// the deadline and a changed original pair must never be accepted.
	// Workspace upload holds both the lifecycle lock and the source
	// grant. A frozen publication must need neither one.
	whileUploading := func(call func(context.Context) error) error {
		t.Helper()
		_, release, err := o.lockLifecycleMutation(ctx, sb.ID)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		short, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- call(short) }()
		select {
		case err := <-done:
			return err
		case <-short.Done():
			return short.Err()
		}
	}
	var renewal any
	err = whileUploading(func(c context.Context) error {
		var err error
		renewal, err = o.PublishCheckpoint(c, apiKey, sb.ID, api.LiveExportOptions{CheckpointID: "same", TTL: 2 * time.Minute})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	prior := token
	token = renewal.(types.LiveExportResult).Result
	renewed := load()
	if renewed.InstanceID != bTarget.InstanceID || renewed.Import.Root.ExpiresAt <= bTarget.Import.Root.ExpiresAt {
		t.Fatal("renewal did not extend the original target")
	}
	token = prior
	bTarget = load()
	if bTarget.TemplateID != sb.TemplateID || bTarget.Import.Root.ExpiresAt != renewed.Import.Root.ExpiresAt {
		t.Fatal("old token shortened renewal")
	}
	unrelated := cloneSandbox(bTarget)
	unrelated.Import.Original.Ref += "different"
	if _, err := receiver.refreshImport(ctx, bTarget, unrelated); !errors.Is(err, api.ErrAlreadyExists) {
		t.Fatal("different root", err)
	}
	status, err := receiver.ListWorkspaces(ctx, bTarget.ID, apiKey)
	if err != nil || len(status.Workspaces) != 2 || receiver.LiveLocalized(ctx, bTarget) {
		t.Fatal("pre-launch", status, err)
	}
	if _, err = receiver.ExportWorkspace(ctx, bTarget.ID, apiKey, "reserved", api.WorkspaceExportOptions{}); !errors.Is(err, api.ErrWorkspaceConflict) {
		t.Fatal("unattached slot", err)
	}
	// E and its only bound workspace must share one slot. Reuse this
	// inventory on the subsequent whole-E receiver.
	workspaceRequest := func(target *types.Sandbox) *workspacedisk.Request {
		return &workspacedisk.Request{Name: "work", Source: target.ResumeSource.Ref, SourceDir: filepath.Join(target.BaseDir, "checkpoint")}
	}
	if err = receiver.receiveWorkspace(ctx, bTarget, workspaceRequest(bTarget)); err != nil {
		t.Fatal("one-slot export", err)
	}
	if err = receiver.receiveLive(ctx, bTarget, types.TemplateID{}); err != nil {
		t.Fatal("receive", err)
	}
	t.Setenv("MANIFEST_KEY", sb.ManifestKey)
	spec := configsock.ArtifactPrepareSpec{FrozenStatus: &bTarget.Import.Status, LiveRefs: bTarget.Import.Root.Refs, RootSourceKind: string(bTarget.ResumeSource.Kind), RootRef: bTarget.ResumeSource.Ref, LaunchMode: string(types.LaunchCold), RelativeDir: filepath.Join(bTarget.BaseDir, "checkpoint")}
	prepare := func() {
		result, err := taskartifact.Prepare(ctx, spec)
		if err != nil || result.Summary.RootSource != bTarget.ResumeSource {
			t.Fatal("target prepare", err)
		}
	}
	prepare()
	// Adding an empty slot derives only a new E. The old disk must not
	// be converted to a private copy, even after its holder localizes.
	withSlot := spec
	withSlot.SBXCreateWorkspaces = []workspace.Prepared{{Name: "extra", Mounts: []workspace.Mount{{Path: "/extra"}}}}
	derived, err := taskartifact.Prepare(ctx, withSlot)
	if err != nil {
		t.Fatal("derive Live SBX", err)
	}
	if len(derived.SourceSandboxConfig.Boot.Disks) != 3 || derived.SourceSandboxConfig.Boot.Disks[2].Slot == nil || !types.IsPreparedSandboxRef(derived.Summary.DerivedSandboxRef) {
		t.Fatal("missing derived empty slot")
	}
	parents := derived.SourceSandboxConfig.Boot.Root.BaseFromRefs
	if len(parents) != 1 {
		t.Fatal("missing embedded root parent", parents)
	}
	parent, err := manifest.ParseBaseRef(parents[0])
	original, parseErr := manifest.ParseBaseRef(spec.RootRef)
	if err != nil || parseErr != nil || parent.Source == "" || parent.Service().String() != original.Service().String() {
		t.Fatal("derived E lost embedded root binding", err, parseErr)
	}
	refDisk, err := manifest.ParseBaseRef(derived.SourceSandboxConfig.Boot.Disks[0].Base)
	if err != nil || refDisk.Scheme != manifest.RefSchemeLive || refDisk.Source == "" || refDisk.Service().String() != d.Base {
		t.Fatal("derived E lost the exact Live binding", err)
	}
	for !receiver.liveStorageReady(ctx, bTarget) {
		select {
		case <-ctx.Done():
			t.Fatal("target not localized")
		case <-time.After(100 * time.Millisecond):
		}
	}
	if receiver.LiveLocalized(ctx, bTarget) {
		t.Fatal("unstarted import advertised offline readiness")
	}
	waitReleased := func() {
		t.Helper()
		for {
			rows, e := o.ListCheckpoints(ctx, apiKey, sb.ID)
			if e != nil {
				t.Fatal(e)
			}
			if len(rows) == 1 && rows[0].LiveSessions == 0 {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatal("source not released")
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	waitReleased()
	// The derived layer must still work after both the preparer and
	// the upstream session have gone away.
	func() {
		st, err := workspacedisk.StorageContext(ctx, receiver.cfg.ManifestConfig, sb.ManifestKey)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		view, access, err := st.OpenCheckpointLiveAccess(ctx, spec.RelativeDir)
		if err != nil {
			t.Fatal(err)
		}
		defer access.Close()
		full, _, err := view.OpenLive(ctx, parent)
		if err != nil {
			t.Fatal(err)
		}
		root, err := sandboxfile.Open(ctx, full)
		if err != nil {
			t.Fatal(err)
		}
		defer root.Close()
		var check [1]byte
		if _, err = root.Payload.ReadAt(ctx, check[:], 4097); err != nil || check[0] != 0x51 {
			t.Fatal("derived root after localization", check, err)
		}
		stream, _, err := view.OpenLive(ctx, refDisk)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		var buf [1]byte
		if _, err = stream.ReadAt(ctx, buf[:], 4097); err != nil || buf[0] != 0x51 {
			t.Fatal("derived disk after localization", buf, err)
		}
	}()
	fresh := cloneSandbox(bTarget)
	fresh.InstanceID = ""
	fresh.ID, fresh.RunID = "fresh", "fresh-run"
	fresh.State, fresh.LaunchMode = types.StateStarting, types.LaunchCold
	fresh.TemplateID = tmpl.String()
	fresh.BaseDir = nodepath.SandboxBaseDir(receiver.cfg.Paths.BaseRoot, fresh.ID)
	fresh.ResumeSource = types.ResumeSource{}
	fresh.WorkspacePlan = nil
	if err = receiver.selectLiveTemplate(ctx, fresh, tmpl); err != nil {
		t.Fatal(err)
	}
	if err = receiver.st.Put(ctx, fresh); err != nil {
		t.Fatal("fresh", err)
	}
	if err = receiver.receiveLive(ctx, fresh, tmpl); err != nil {
		t.Fatal("template receive", err)
	}
	if committed, err := receiver.st.CommitPreparedRunning(ctx, fresh, bTarget.ResumeSource); err != nil || !committed {
		t.Fatal("template commit", committed, err)
	}
	fresh, err = receiver.st.Get(ctx, fresh.ID)
	if err != nil || fresh.Import == nil || !fresh.Import.EverRan || fresh.ResumeSource != bTarget.ResumeSource {
		t.Fatal("template not durable", err)
	}
	waitReleased()
	binding, err := newLiveDisk("reserved", d, *origin, nil)
	if err != nil {
		t.Fatal(err)
	}
	binding.Attempt, binding.Run = diskctl.NewBindAttemptID(), fresh.RunID
	fresh.Import.Disks = append(fresh.Import.Disks, binding)
	if err = receiver.st.SaveImport(ctx, fresh); err != nil {
		t.Fatal("add dependency", err)
	}
	if receiver.LiveLocalized(ctx, fresh) {
		t.Fatal("new disk inherited prior completion")
	}
	if err = receiver.receiveLive(ctx, fresh, tmpl); err != nil {
		t.Fatal("new disk receive", err)
	}
	waitReleased()
	if !receiver.LiveLocalized(ctx, fresh) {
		t.Fatal("disk not localized")
	}
	// Use real private receiver metadata with a recovered E. Neither
	// reconciliation nor a conflicting identity may dial the publisher.
	testLiveResetSlots(t, receiver, fresh, binding, portable, data)
	initial, err := newLiveDisk("reserved", d, *origin, nil)
	if err != nil {
		t.Fatal(err)
	}
	staged := cloneSandbox(fresh)
	staged.Import.Disks = []types.LiveDiskBinding{initial}
	if err = receiver.receiveLive(ctx, staged, tmpl); err != nil {
		t.Fatal("initial choice receive", err)
	}
	waitReleased()
	testLiveResetSlots(t, receiver, staged, initial, portable, data)
	req := livewire.Request{Authority: route.Address, ExportID: route.ExportID, View: "workspace", Disk: "work"}
	conn, rawView, err := livewire.Dial(ctx, req, sb.APISecret)
	if err != nil {
		t.Fatal("connect workspace", err)
	}
	defer conn.Close()
	var view liveDiskView
	if err = json.Unmarshal(rawView, &view); err != nil || view.Disk.Base != d.Base {
		t.Fatal("disk view", err)
	}
	if _, _, err = livewire.Dial(ctx, req, sb.APISecret); !errors.Is(err, livewire.ErrBusy) {
		t.Fatal("limit", err)
	}
	other := cloneSandbox(bTarget)
	other.ID, other.BaseDir = "independent", t.TempDir()
	if err = receiver.receiveWorkspace(ctx, other, workspaceRequest(other)); !errors.Is(err, livewire.ErrBusy) {
		t.Fatal("workspace bypassed independent reader", err)
	}
	// The data connection belongs to the independent unit. A listener
	// restart must preserve that unit's reservation and reject a second
	// connection until the old process actually exits.
	stop()
	restarted, err := o.StartLiveService(ctx)
	if err != nil {
		t.Fatal("restart source supervision", err)
	}
	stop = restarted
	if _, _, err = livewire.Dial(ctx, req, sb.APISecret); !errors.Is(err, livewire.ErrBusy) {
		t.Fatal("restart released a live reservation", err)
	}
	if err = whileUploading(func(c context.Context) error {
		return o.WithdrawCheckpoint(c, apiKey, sb.ID, "same")
	}); err != nil {
		t.Fatal(err)
	}
	if err = o.DeleteCheckpoint(ctx, apiKey, sb.ID, "same"); err != nil {
		t.Fatal(err)
	}
	if err = receiver.receiveLive(ctx, bTarget, types.TemplateID{}); err != nil {
		t.Fatal("offline recovery", err)
	}
	prepare()
	rows, err := o.ListCheckpoints(ctx, apiKey, sb.ID)
	if err != nil || len(rows) != 1 || !rows[0].Deleting || rows[0].LiveSessions != 1 {
		t.Fatal("delete", rows, err)
	}
	var customer [32]byte
	for i := range customer {
		customer[i] = 0xaa
	}
	client, err := live.NewSession(ctx, conn, customer, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	reader, err := client.Open(ctx, d.Base, false)
	if err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err = reader.ReadAt(ctx, b[:], 4097); err != nil || b[0] != 0x51 {
		t.Fatal("cold read", b, err)
	}
	reader.Close()
	client.Close()
	conn.Close()
	for {
		rows, err = o.ListCheckpoints(ctx, apiKey, sb.ID)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) == 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("session did not retire", rows)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func TestLiveFirstLaunchFailurePolicy(t *testing.T) {
	sb := &types.Sandbox{Import: &types.ImportState{Imported: true, Root: &livesource.Source{}}}
	for _, tc := range []struct {
		stage    string
		err      error
		terminal bool
	}{
		{"live_source", errors.Join(api.ErrWorkspaceUnavailable, livewire.ErrBusy), false},
		{"live_source", api.ErrNotAllowed, true},
		{"live_source", livewire.ErrDenied, true},
		{"live_source", livewire.ErrProtocol, true},
		{"live_source", livesource.ErrInvalid, true},
		{"artifact_prepare", errors.New("wrong S/E pair"), true},
		{"runtime", errors.New("guest launch failed"), true},
		{"placement", errors.New("transient"), false},
		{"runtime", context.Canceled, false},
	} {
		if failedFirstLiveImport(sb, launchFailed(tc.stage, tc.err)) != tc.terminal {
			t.Fatal(tc.stage, tc.err)
		}
	}
	sb.Import.EverRan = true
	if failedFirstLiveImport(sb, launchFailed("runtime", api.ErrNotAllowed)) {
		t.Fatal("ordinary resume became terminal")
	}
}

func TestLiveDeleteWithAdmittedReaderSurvivesRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	f := newSandboxFinalizerFixture(t, "delete-reader")
	s, id := f.o.st, f.sb.ID
	if ok, e := s.SetPausing(ctx, id, f.sb.RunID, true); e != nil || !ok {
		t.Fatal(ok, e)
	}
	root := types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: "file://first.sandbox"}
	if ok, e := s.CommitPaused(ctx, id, f.sb.RunID, root, "held"); e != nil || !ok {
		t.Fatal(ok, e)
	}
	sb, err := s.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	p := store.LivePublication{SandboxID: id, CheckpointID: "held", InstanceID: sb.InstanceID, Plan: []byte("frozen")}
	p, err = p.Next(time.Now().UnixMilli(), 0, 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.PublishLive(ctx, p, root); err != nil {
		t.Fatal(err)
	}
	reader, err := s.ReserveLive(ctx, p, "whole", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	reader.Boot, reader.Invocation, reader.PID, reader.StartTicks = "boot", "unit", 42, 1
	if err = s.IdentifyLive(ctx, reader); err != nil {
		t.Fatal(err)
	}
	if err = s.AdmitLive(ctx, reader); err != nil {
		t.Fatal(err)
	}
	if err = s.WithdrawLive(ctx, p, root); err != nil {
		t.Fatal(err)
	}
	if ok, e := s.BeginSandboxDelete(ctx, sb); e != nil || !ok {
		t.Fatal(ok, e)
	}
	recovered := New(f.o.cfg, s, &sandboxFinalizerLauncher{}, &sandboxFinalizerVS{}, f.o.log)
	if err = recovered.ReconcileSandboxes(ctx); err != nil {
		t.Fatal(err)
	}
	if err = recovered.finalizeSandboxDeleteOnce(ctx, id); !errors.Is(err, store.ErrLiveProtected) {
		t.Fatal("reader lost protection", err)
	}
	if _, err = os.Stat(filepath.Join(sb.BaseDir, "owned")); err != nil {
		t.Fatal(err)
	}
	if ok, e := s.FinishLive(ctx, reader); e != nil || !ok {
		t.Fatal(ok, e)
	}
	if err = recovered.DrainSandboxDeletes(ctx); err != nil {
		t.Fatal(err)
	}
	if got, e := s.Get(ctx, id); got != nil || e != nil {
		t.Fatal("parent not released", e)
	}
	if _, err = os.Stat(sb.BaseDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("directory retained", err)
	}
}

func TestLiveFirstDialFailureKeepsRefresh(t *testing.T) {
	o := newSandboxFinalizerFixture(t, "dial-live").o
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	if err = l.Close(); err != nil {
		t.Fatal(err)
	}
	route := livesource.Route{Address: addr, ExportID: "50000000-0000-4000-8000-000000000000"}
	sb := &types.Sandbox{Import: &types.ImportState{Imported: true, Root: &livesource.Source{Route: route}}}
	for _, tc := range []struct {
		expiry      int64
		cause, kind error
	}{
		{0, livewire.ErrUnreached, api.ErrWorkspaceUnavailable}, {1, errLiveExpired, api.ErrWorkspaceConflict},
	} {
		sb.Import.Root.ExpiresAt = tc.expiry
		_, _, err = o.dialLive(t.Context(), sb, liveInputs(sb)[0])
		if !errors.Is(err, tc.cause) || !errors.Is(err, tc.kind) || failedFirstLiveImport(sb, launchFailed("live_source", err)) {
			t.Fatal(err)
		}
	}
}

func TestLiveColdViewAtFirstConnect(t *testing.T) {
	s, e := manifest.NewLiveObjectRef([32]byte{1}).String(), manifest.NewLiveObjectRef([32]byte{2}).String()
	pair := types.ResumeSource{Kind: types.ResumeSourceSnapshot, Ref: s, SandboxRef: e}
	cold := (&types.ImportState{Original: pair}).ColdSource()
	for _, atImport := range []bool{false, true} {
		sb := &types.Sandbox{LaunchMode: types.LaunchCold, State: types.StateStarting, ResumeSource: pair, Import: &types.ImportState{Imported: true, Original: pair, Cold: atImport, Root: &livesource.Source{Refs: []string{s, e}, SandboxIndexes: []int{1}}}}
		if atImport {
			sb.ResumeSource = cold
		}
		in := liveInputs(sb)[0]
		if in.view != "sandbox" || len(in.refs()) != 1 || in.alias != types.LiveColdAlias || in.refs()[0] != cold.Ref || cold.Ref == e || sb.LaunchSource() != cold {
			t.Fatal("not E only", atImport)
		}
		if err := validateSandboxPreparedPair(configsock.ArtifactPrepareSummary{RootSource: cold}, sb, types.TemplateID{}); err != nil {
			t.Fatal(err)
		}
		if err := validateSandboxPreparedPair(configsock.ArtifactPrepareSummary{RootSource: pair}, sb, types.TemplateID{}); err == nil {
			t.Fatal("accepted snapshot instead of E")
		}
		if !atImport {
			sb.LaunchMode = types.LaunchMemory
			retry := liveInputs(sb)[0]
			if sb.LaunchSource() != pair || retry.view != "whole" || retry.alias == in.alias || retry.refs()[1] != e {
				t.Fatal("lost S/E for retry")
			}
		}
	}
}

func TestLiveHandshakeTimeoutAllowsSameImportRetry(t *testing.T) {
	for _, at := range []string{"source", "target"} {
		t.Run(at, func(t *testing.T) { testLiveHandshakeTimeout(t, at) })
	}
}

func testLiveHandshakeTimeout(t *testing.T, at string) {
	o, sb, _ := runningWorkspaceFixture(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	route := livesource.Route{Address: listener.Addr().String(), ExportID: "50000000-0000-4000-8000-000000000000"}
	sb.APISecret = strings.Repeat("1", 64)
	sb.Import = &types.ImportState{Imported: true, Root: &livesource.Source{Route: route}}
	in := liveInputs(sb)[0]
	// Withhold the first response after accepting the client's proof. The
	// second exchange uses the exact same import and publication.
	serve := func(reply bool) error {
		conn, err := listener.Accept()
		if err != nil {
			return err
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(5 * time.Second))
		ch, err := livewire.Accept(conn, route.Address)
		if err != nil {
			return err
		}
		if err = ch.Authenticate(conn, sb.APISecret); err != nil {
			return err
		}
		if !reply && at == "source" {
			// Startup exceeded the publisher deadline. The best effort
			// 503 cannot be sent. The target still has time remaining.
			if err := conn.SetWriteDeadline(time.Now().Add(-time.Second)); err != nil {
				return err
			}
			livewire.Reject(conn, 503)
			return nil
		}
		if !reply {
			_, err = conn.Read(make([]byte, 1))
			if errors.Is(err, io.EOF) {
				return nil
			}
			return livewire.ErrProtocol
		}
		data, err := ch.Success(sb.APISecret, []byte("{}"))
		if err != nil {
			return err
		}
		_, err = conn.Write(data)
		return err
	}
	done := make(chan error, 1)
	go func() {
		if err := serve(false); err != nil {
			done <- err
			return
		}
		done <- serve(true)
	}()
	cause := livewire.ErrUnreached
	o.cfg.Checkpoint.LiveListen.HandshakeTimeout = "3s"
	if at == "target" {
		o.cfg.Checkpoint.LiveListen.HandshakeTimeout = "500ms"
		cause = context.DeadlineExceeded
	}
	conn, _, err := o.dialLive(t.Context(), sb, in)
	if conn != nil {
		conn.Close()
		t.Fatal("handoff on timeout")
	}
	if !errors.Is(err, api.ErrWorkspaceUnavailable) || !errors.Is(err, cause) || failedFirstLiveImport(sb, launchFailed("live_source", err)) {
		t.Fatal("terminal handshake timeout", err)
	}
	o.cfg.Checkpoint.LiveListen.HandshakeTimeout = "5s"
	conn, raw, err := o.dialLive(t.Context(), sb, in)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	if err = <-done; err != nil || string(raw) != "{}" {
		t.Fatal("retry", err)
	}
}

func testLiveResetSlots(t *testing.T, o *Orchestrator, sb *types.Sandbox, binding types.LiveDiskBinding, cfg rtconfig.PortableSandboxConfig, data []byte) {
	t.Helper()
	ctx := t.Context()
	dir := filepath.Join(sb.BaseDir, "checkpoint")
	st, err := workspacedisk.StorageContext(ctx, o.cfg.ManifestConfig, sb.ManifestKey)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	receiver := dir
	if binding.Attempt != "" {
		receiver = filepath.Join(dir, ".live", "binds", binding.Attempt)
	}
	owner, err := st.OpenLiveCheckpoint(ctx, receiver)
	if err != nil {
		t.Fatal(err)
	}
	id, ok := owner.BindingID(binding.Alias)
	if err := owner.Close(); err != nil || !ok {
		t.Fatal("private disk binding", err)
	}
	pinned := binding.Disk
	r, err := manifest.ParseBaseRef(pinned.Base)
	if err != nil || pinned.Size == nil {
		t.Fatal("disk graph", err)
	}
	r.Source = "b" + id
	pinned.Base = r.String()
	saved := cfg.Boot.Disks[1]
	defer func() { cfg.Boot.Disks[1] = saved }()
	kind := "hot"
	if binding.Attempt == "" {
		kind = "initial"
	}
	for _, state := range []string{"empty", "committed", "conflict"} {
		t.Run("reset-"+kind+"-"+state, func(t *testing.T) {
			old := cloneSandbox(sb)
			old.DeadRunID = binding.Run
			intent := binding
			intent.Pending = binding.Attempt != ""
			old.Import.EverRan = intent.Pending
			old.Import.Disks = []types.LiveDiskBinding{intent}
			slot := &cfg.Boot.Disks[1]
			*slot = saved
			if state != "empty" {
				slot.PureBlock, slot.Base = true, pinned.Base
				slot.Binding = &rtconfig.SlotBinding{ID: "medium", SizeBytes: *pinned.Size, SourceID: pinned.Identity()}
				if state == "conflict" {
					slot.Binding.SourceID = "another-medium"
				}
			}
			raw, err := rtconfig.MarshalPortableSandboxConfig(&cfg)
			if err != nil {
				t.Fatal(err)
			}
			e, err := sandboxfile.BuildSource(sparse.Dense(bytes.NewReader(data), uint64(len(data))), nil, raw)
			if err != nil {
				t.Fatal(err)
			}
			sink := snapshot.NewFileSink(dir, sb.ID, nil, false, nil)
			defer sink.Close()
			ref, path, err := sink.AbsorbSandbox(ctx, e)
			if err != nil {
				t.Fatal(err)
			}
			if err = sink.CommitSandbox(ctx, ref, path); err != nil {
				t.Fatal(err)
			}
			err = o.reconcileResetLiveDisks(ctx, old, types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: ref})
			got := old.Import.Disks
			switch state {
			case "empty":
				if err != nil || len(got) != 0 {
					t.Fatal("undelivered intent", err)
				}
			case "committed":
				if err != nil || len(got) != 1 || got[0].Pending || got[0].Attempt != binding.Attempt {
					t.Fatal("lost reply", err)
				}
			case "conflict":
				if !errors.Is(err, api.ErrWorkspaceConflict) || len(got) != 1 || got[0].Pending != intent.Pending {
					t.Fatal("unexpected medium", err)
				}
			}
		})
	}
}

func TestLiveTemplateRefreshDurable(t *testing.T) {
	dir := t.TempDir()
	o := migrationOrchestrator(t, dir, []byte("runtime"))
	ctx := t.Context()
	old := migrationSandbox(t, dir, "live-renew", strings.Repeat("6", 64), "manifest://"+strings.Repeat("b", 64))
	route := livesource.Route{Address: "127.0.0.1:8000", ExportID: "50000000-0000-4000-8000-000000000000", ExpiresAt: 10}
	rt := manifest.RuntimeIdentity{Basename: "runtime.erofs", Digest: strings.Repeat("a", 64)}
	id, err := liveTemplateID(old.Profile, route, rt)
	if err != nil {
		t.Fatal(err)
	}
	old.TemplateID = id
	old.Import = &types.ImportState{Imported: true, Original: old.ResumeSource, Root: &livesource.Source{Route: route}}
	if err := o.st.Put(ctx, old); err != nil {
		t.Fatal(err)
	}
	next := cloneSandbox(old)
	next.Import.Root.Address = "127.0.0.1:8001"
	next.Import.Root.ExpiresAt = 20
	want, err := liveTemplateID(old.Profile, next.Import.Root.Route, rt)
	if err != nil {
		t.Fatal(err)
	}
	current, err := o.refreshImport(ctx, old, next)
	if err != nil || current.TemplateID != want || old.TemplateID != id || old.Import.Root.ExpiresAt != 10 {
		t.Fatal("extend frozen snapshot locator", err)
	}
	if err := o.st.RefreshImport(ctx, old, id); err == nil {
		t.Fatal("stale revision overwrote renewal")
	}
	if _, err = o.refreshImport(ctx, current, old); err != nil {
		t.Fatal(err)
	}
	stored, err := o.st.Get(ctx, old.ID)
	if err != nil || stored.TemplateID != want || stored.Import.Root.Route != next.Import.Root.Route {
		t.Fatal("route and locator diverged after replay", err)
	}
}
