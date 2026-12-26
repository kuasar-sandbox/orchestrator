package orch

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/configsock"
	"github.com/kuasar-sandbox/orchestrator/internal/launcher"
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"github.com/kuasar-sandbox/orchestrator/internal/migrationtoken"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
)

func TestLiveSnapshotTemplateRuntimeErrors(t *testing.T) {
	dir := t.TempDir()
	o := migrationOrchestrator(t, dir, []byte("runtime"))
	sb := &types.Sandbox{Profile: types.ProfileE2B}
	file := filepath.Join(dir, "guest.bundle")
	o.cfg.Sandbox.Boot.Runtime = file
	writeRuntimeLabelBundle(t, file, strings.Repeat("a", 64))
	route := livesource.Route{Address: "127.0.0.1:8000", ExportID: "50000000-0000-4000-8000-000000000000"}
	id, err := liveTemplateID(sb.Profile, route, manifest.RuntimeIdentity{Basename: filepath.Base(file), Digest: strings.Repeat("b", 64)})
	if err != nil {
		t.Fatal(err)
	}
	tmpl, err := types.ParseTemplateID(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.selectLiveTemplate(t.Context(), sb, tmpl); !errors.Is(err, migrationtoken.ErrIncompatible) || sb.Import != nil {
		t.Fatal("digest mismatch", err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := o.selectLiveTemplate(canceled, sb, tmpl); !errors.Is(err, context.Canceled) || sb.Import != nil {
		t.Fatal("canceled", err)
	}
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(file, 0700); err != nil {
		t.Fatal(err)
	}
	if err := o.selectLiveTemplate(t.Context(), sb, tmpl); err == nil || errors.Is(err, migrationtoken.ErrIncompatible) || sb.Import != nil {
		t.Fatal("unreadable bundle", err)
	}
}

func TestLivePortableV2OfflineReexport(t *testing.T) {
	for _, mode := range []string{"disk", "snapshot", "cold"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			o := migrationOrchestrator(t, dir, []byte("runtime"))
			o.cfg.Checkpoint.MigrationV2 = true
			sb := migrationSandbox(t, dir, "portable", strings.Repeat("6", 64), "manifest://"+strings.Repeat("b", 64)+"@runtime:guest.bundle:digest:"+strings.Repeat("a", 64))
			_, key := defaultTestCredentials(t, sb.ManifestKey)
			if mode == "disk" {
				sb.ResumeSource = types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: sb.ResumeSource.SandboxRef}
			}
			if mode == "snapshot" {
				installSnapshotRuntimeAdmissionStub(t, o, configsock.SnapshotRuntimeCompatible)
			}
			size := int64(8192)
			status := []workspace.FrozenStatus{{Name: "project", Mounts: []workspace.Mount{{Path: "/data"}}, State: "attached", SizeBytes: &size}}
			token, err := o.mintVersionedToken(ctx, sb, sb.ResumeSource, nil, status, 2)
			if err != nil {
				t.Fatal(err)
			}
			var opts api.ImportOptions
			if mode == "cold" {
				opts.Memory = new(bool)
			}
			pair := store.KeyPair{APISecret: sb.APISecret, ManifestKey: sb.ManifestKey}
			imported, err := o.importSandboxWithKey(ctx, pair, token, "target", migrationtoken.Expectations{}, nil, 0, opts)
			if err != nil {
				t.Fatal("import", err)
			}
			exported, err := o.ExportSandbox(ctx, key, imported.ID, false, true, "")
			if err != nil {
				t.Fatal("offline export", err)
			}
			p, err := migrationtoken.Open(migrationtoken.KeyMaterial{APISecret: sb.APISecret, ManifestKey: sb.ManifestKey}, exported.Result)
			want := imported.ResumeSource
			if err != nil || p.Version != 2 || p.ResumeSourceKind != want.Kind || p.ResumeSourceRef != want.Ref || p.ResumeSandboxRef != want.SandboxRef || !reflect.DeepEqual(p.WorkspaceStatus, status) {
				t.Fatal("changed portable view", err)
			}
			different := want
			different.Ref = "manifest://" + strings.Repeat("f", 64)
			if matchesPortableImport(imported.Import, different) {
				t.Fatal("used stale disk table")
			}
			imported.Import.EverRan = true
			if matchesPortableImport(imported.Import, want) {
				t.Fatal("reused status after launch")
			}
		})
	}
}

func retainedLiveFixture(t *testing.T, automatic bool) (sandboxFinalizerFixture, store.LivePublication, types.ResumeSource) {
	t.Helper()
	f := newSandboxFinalizerFixture(t, "live-retained", automatic)
	resetLifecycle(t, f.o)
	s, ctx := f.o.st, t.Context()
	if ok, e := s.SetPausing(ctx, f.sb.ID, f.sb.RunID, true); e != nil || !ok {
		t.Fatal(ok, e)
	}
	root := types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: "file://first.sandbox"}
	if ok, e := s.CommitPaused(ctx, f.sb.ID, f.sb.RunID, root, "held"); e != nil || !ok {
		t.Fatal(ok, e)
	}
	p := store.LivePublication{SandboxID: f.sb.ID, CheckpointID: "held", InstanceID: f.sb.InstanceID, Plan: []byte("frozen")}
	p, err := p.Next(time.Now().UnixMilli(), 0, 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.PublishLive(ctx, p, root); err != nil {
		t.Fatal(err)
	}
	return f, p, root
}

func TestLiveResetKeepsRetainedPublication(t *testing.T) {
	for _, mode := range []string{"automatic", "manual", "reader", "protected-expiry"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			f, p, root := retainedLiveFixture(t, mode != "manual")
			o, id := f.o, f.sb.ID
			if err := o.Reset(ctx, id, f.apiKey); err != nil {
				t.Fatal("paused no-op", err)
			}
			sb, err := o.st.Get(ctx, id)
			if err != nil || sb.ResumeSource != root {
				t.Fatal("changed source", err)
			}
			sb.State, sb.RunID = types.StateRunning, "next-run"
			if err := o.st.Put(ctx, sb); err != nil {
				t.Fatal(err)
			}
			if mode == "reader" {
				l, err := o.st.ReserveLive(ctx, p, "whole", "", 1)
				if err != nil {
					t.Fatal(err)
				}
				l.Boot, l.Invocation, l.PID, l.StartTicks = "boot", "inv", 42, 1
				if err = o.st.IdentifyLive(ctx, l); err != nil {
					t.Fatal(err)
				}
				if err = o.st.AdmitLive(ctx, l); err != nil {
					t.Fatal(err)
				}
			}
			if ok, err := o.st.CommitSandboxDead(ctx, sb); !ok || err != nil {
				t.Fatal("dead", ok, err)
			}
			dead, err := o.st.Get(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			o.prepareReset = func(context.Context, *types.Sandbox) (types.ResumeSource, error) { return resetSource(dead), nil }
			if mode == "protected-expiry" {
				o.resetNow = func() time.Time { return time.Unix(dead.DeadUnix, 0).Add(o.cfg.Sandbox.DeadTTLDur() + time.Second) }
			}
			if mode == "manual" {
				if err := o.Reset(ctx, id, f.apiKey); err != nil {
					t.Fatal(err)
				}
			} else {
				if dead.ResetState != "pending" {
					t.Fatal(dead.ResetState)
				}
				renewed, err := p.Next(time.Now().UnixMilli(), 0, 0, 10)
				if err != nil {
					t.Fatal(err)
				}
				if err = o.st.PublishLive(ctx, renewed, root); err != nil {
					t.Fatal("reuse while pending", err)
				}
				if retry, err := o.completeSandboxResetOnce(ctx, dead, func() bool { return false }); retry || err != nil {
					t.Fatal(retry, err)
				}
			}
			after, err := o.st.Get(ctx, id)
			if err != nil || after.State != types.StatePaused || after.ResumeSource != resetSource(dead) {
				t.Fatal("no recovered root", err)
			}
			pub, err := o.st.LivePublication(ctx, id, "held", true)
			if err != nil || !pub.Active(time.Now().UnixMilli()) || pub.ExportID != p.ExportID || !bytes.Equal(pub.Plan, p.Plan) || (pub.Sessions == 1) != (mode == "reader") {
				t.Fatal("lost retained publisher", err)
			}
			if err := o.Reset(ctx, id, f.apiKey); err != nil {
				t.Fatal("repeat Reset", err)
			}
			if _, err := o.st.BeginSandboxDelete(ctx, after); !errors.Is(err, store.ErrLiveProtected) {
				t.Fatal("parent protection", err)
			}
		})
	}
}

func TestLiveLastReaderReschedulesPausedCleanup(t *testing.T) {
	testLiveLastReaderCleanup(t, false)
}

func TestMaintenanceLastLiveReaderCleanupHandoff(t *testing.T) {
	testLiveLastReaderCleanup(t, true)
}

func testLiveLastReaderCleanup(t *testing.T, drain bool) {
	t.Helper()
	ctx := t.Context()
	f, p, root := retainedLiveFixture(t, false)
	o, id := f.o, f.sb.ID
	sb, err := o.st.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	sb.RunID, sb.RunDir, sb.VswitchPort, sb.FloatingIP, sb.InnerIP, sb.PortMAC = "", "", "", "", "", ""
	sb.ResumeSource = types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: "file://" + strings.Repeat("b", 64) + ".sandbox@digest:" + strings.Repeat("b", 64)}
	if err = o.st.Put(ctx, sb); err != nil {
		t.Fatal(err)
	}
	if err = os.MkdirAll(filepath.Join(sb.BaseDir, "checkpoint"), 0700); err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(t.TempDir(), "selection")
	t.Setenv("LIVE_CLEANUP_SELECTION", output)
	checkpointCleanupTool(t, o, "printf '%s\\n' \"$@\" >> \"$LIVE_CLEANUP_SELECTION\"\n")
	l, err := o.st.ReserveLive(ctx, p, "whole", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	l.Boot, l.Invocation, l.PID, l.StartTicks = "boot", "reader", 42, 1
	if err = o.st.IdentifyLive(ctx, l); err != nil {
		t.Fatal(err)
	}
	if err = o.st.AdmitLive(ctx, l); err != nil {
		t.Fatal(err)
	}
	if err = o.st.WithdrawLive(ctx, p, root); err != nil {
		t.Fatal(err)
	}
	if err = o.DeleteCheckpoint(ctx, f.apiKey, id, "held"); err != nil {
		t.Fatal(err)
	}
	first, err := os.ReadFile(output)
	if err != nil || !strings.Contains(string(first), root.Ref) || !strings.Contains(string(first), sb.ResumeSource.Ref) {
		t.Fatal("initial sweep missed a pinned root", err)
	}
	service := &liveService{o: o}
	unlock := func() {}
	if drain {
		if status, err := o.Maintenance(ctx, "draining"); err != nil || status.LiveSessions != 1 {
			t.Fatal(status, err)
		}
		// Force the window between durable session removal and deferred
		// cleanup. The final reader is gone but cleanup still owns the SID.
		unlock = sync.OnceFunc(o.lifecycle.Lock(id))
		defer unlock()
	}
	if err = service.finishLiveSession(ctx, id, l); err != nil {
		t.Fatal(err)
	}
	if drain {
		got, err := o.Maintenance(ctx, "sealed")
		if !errors.Is(err, configsock.ErrMaintenanceConflict) || got.Drained || got.LiveSessions != 0 || got.Inflight == 0 {
			t.Fatal(got, err)
		}
		unlock()
	}
	service.wg.Wait()
	deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err = o.acceptedOps.Drain(deadline); err != nil {
		t.Fatal(err)
	}
	all, err := os.ReadFile(output)
	if err != nil || !bytes.HasPrefix(all, first) {
		t.Fatal("cleanup trace", err)
	}
	again := string(all[len(first):])
	if strings.Contains(again, root.Ref) || !strings.Contains(again, sb.ResumeSource.Ref) || !strings.Contains(again, "--retain\n[]\n") {
		t.Fatal("last reader did not request a fresh paused sweep")
	}
}

func TestLiveRuntimeDigestRevision(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "runtime")
	write := func(path, body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	var cache liveRuntimeDigest
	defer cache.close()
	reads := 0
	hash := func(r io.Reader) (string, error) {
		reads++
		return sha256Reader(r)
	}
	check := func(body string, wantReads int) {
		t.Helper()
		dig, err := cache.sum(path, hash)
		want, _ := sha256Reader(strings.NewReader(body))
		if err != nil || dig != want || reads != wantReads {
			t.Fatal("digest or full reads", err, reads)
		}
	}
	write(path, "first")
	check("first", 1)
	check("first", 1)
	write(path+".new", "other")
	if err := os.Rename(path+".new", path); err != nil {
		t.Fatal(err)
	}
	check("other", 2)
	check("other", 2)
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	write(path, "third")
	if err := os.Chtimes(path, before.ModTime(), before.ModTime()); err != nil {
		t.Fatal(err)
	}
	// Force a stat collision even on high resolution filesystems. Only
	// the mutation notification distinguishes the two same-size writes.
	cache.info, err = os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	check("third", 3)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.sum(path, hash); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("missing runtime", err)
	}
	write(path, "prior")
	_, err = cache.sum(path, func(r io.Reader) (string, error) {
		digest, err := hash(r)
		write(path+".new", "after")
		if e := os.Rename(path+".new", path); e != nil {
			t.Fatal(e)
		}
		return digest, err
	})
	if err == nil {
		t.Fatal("issued while runtime was changing")
	}
	check("after", 5)
}

func TestLiveExportEmptyImportSlotDoesNotDial(t *testing.T) {
	dir := t.TempDir()
	o := migrationOrchestrator(t, dir, []byte("runtime"))
	sb := migrationSandbox(t, dir, "empty", strings.Repeat("a", 64), "")
	sb.WorkspacePlan = []workspace.Prepared{{Name: "project", Mounts: []workspace.Mount{{Path: "/data"}}}}
	_, key := defaultTestCredentials(t, sb.ManifestKey)
	ctx := t.Context()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan bool, 1)
	go func() {
		c, err := l.Accept()
		if err == nil {
			c.Close()
		}
		accepted <- err == nil
	}()
	defer l.Close()
	e := manifest.NewLiveObjectRef([32]byte{2}).String()
	sb.State = types.StatePaused
	sb.ResumeSource = types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: e}
	sb.Import = &types.ImportState{
		Imported: true, Original: sb.ResumeSource,
		Root:   &livesource.Source{Route: livesource.Route{ExportID: "50000000-0000-4000-8000-000000000000", Address: l.Addr().String()}, Refs: []string{e}},
		Status: []workspace.FrozenStatus{{Name: "project", State: "unattached", Mounts: sb.WorkspacePlan[0].Mounts}},
	}
	if err = o.st.Put(ctx, sb); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]error{"project": api.ErrWorkspaceConflict, "missing": api.ErrNotFound} {
		if _, err := o.ExportWorkspace(ctx, sb.ID, key, name, api.WorkspaceExportOptions{}); !errors.Is(err, want) {
			t.Fatal(name, err)
		}
	}
	l.Close()
	if <-accepted {
		t.Fatal("contacted the Live publisher for an empty or unknown slot")
	}
}

type exitedLiveSupervisor struct {
	launcher.Launcher
	publisherSupervisor
}

func (exitedLiveSupervisor) LiveGone(context.Context, string, launcher.LiveProcess) (bool, error) {
	return true, nil
}

func TestLiveReconcileFreesIndependentReader(t *testing.T) {
	f, a, root := retainedLiveFixture(t, false)
	o, ctx := f.o, t.Context()
	sb := cloneSandbox(f.sb)
	sb.ID, sb.InstanceID, sb.RunID = "other", "", "second-run"
	sb.VswitchPort, sb.FloatingIP, sb.BaseDir, sb.RunDir = "", "", t.TempDir(), t.TempDir()
	materializeTestSandboxCredentials(t, sb)
	if err := o.st.Put(ctx, sb); err != nil {
		t.Fatal(err)
	}
	if ok, err := o.st.SetPausing(ctx, sb.ID, sb.RunID, true); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if ok, err := o.st.CommitPaused(ctx, sb.ID, sb.RunID, root, "held"); !ok || err != nil {
		t.Fatal(ok, err)
	}
	b, err := (store.LivePublication{SandboxID: sb.ID, InstanceID: sb.InstanceID, CheckpointID: "held", Plan: []byte("second")}).Next(time.Now().UnixMilli(), 0, 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if err = o.st.PublishLive(ctx, b, root); err != nil {
		t.Fatal(err)
	}
	for _, p := range []store.LivePublication{a, b} {
		l, err := o.st.ReserveLive(ctx, p, "whole", "", 2)
		if err != nil {
			t.Fatal(err)
		}
		l.Boot, l.Invocation, l.PID, l.StartTicks = "boot", l.ID, 42, 1
		if err = o.st.IdentifyLive(ctx, l); err != nil {
			t.Fatal(err)
		}
		if err = o.st.AdmitLive(ctx, l); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = o.st.ReserveLive(ctx, b, "whole", "", 3); !errors.Is(err, store.ErrLiveBusy) {
		t.Fatal("missing cap", err)
	}
	if err = o.st.WithdrawLive(ctx, a, root); err != nil {
		t.Fatal(err)
	}
	// The supervisor can still account for both dead publishers if one
	// withdrawn publication has an unreadable plan.
	installStoreTrigger(t, f.dbPath, `UPDATE live_publications SET plan=x'01' WHERE withdrawn=1`)
	if _, err = o.st.LiveByExport(ctx, a.ExportID); err == nil {
		t.Fatal("corrupt plan served")
	}
	if ok, err := o.st.DeleteCheckpoint(ctx, a.SandboxID, a.CheckpointID); !ok || err != nil {
		t.Fatal(ok, err)
	}
	o.cfg.Checkpoint.LiveListen.Enabled = false
	o.lc = exitedLiveSupervisor{Launcher: o.lc}
	// A slow storage helper holds A's lifecycle lock. Even the last
	// reader of a deleted root may not hold up the accounting on B.
	unlock := o.lifecycle.Lock(a.SandboxID)
	var stop func()
	done := make(chan error, 1)
	go func() {
		var e error
		stop, e = o.StartLiveService(ctx)
		done <- e
	}()
	select {
	case err = <-done:
		unlock()
	case <-time.After(3 * time.Second):
		unlock()
		<-done
		if stop != nil {
			stop()
		}
		t.Fatal("blocked on unrelated lifecycle lock")
	}
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	if sessions, e := o.st.LiveSessions(ctx); e != nil || len(sessions) != 0 {
		t.Fatal("exited publishers still counted", sessions, e)
	}
	if _, err = o.st.ReserveLive(ctx, b, "whole", "", 2); err != nil {
		t.Fatal("reader quota was not released", err)
	}
}

func TestLiveDeletingParentHidesUnpublishedSibling(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	o := migrationOrchestrator(t, dir, []byte("runtime"))
	sb := migrationSandbox(t, dir, "mixed", strings.Repeat("a", 64), "")
	_, key := defaultTestCredentials(t, sb.ManifestKey)
	sb.MaxCheckpoints = 2
	for _, id := range []string{"held", "sibling"} {
		sb.State, sb.RunID = types.StateRunning, "run-"+id
		sb.ResumeSource = types.ResumeSource{}
		if err := o.st.Put(ctx, sb); err != nil {
			t.Fatal(err)
		}
		if ok, err := o.st.SetPausing(ctx, sb.ID, sb.RunID, true); err != nil || !ok {
			t.Fatal(ok, err)
		}
		root := types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: "file://" + id + ".sandbox"}
		if ok, err := o.st.CommitPaused(ctx, sb.ID, sb.RunID, root, id); err != nil || !ok {
			t.Fatal(ok, err)
		}
	}
	sb, err := o.st.Get(ctx, sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	p, err := (store.LivePublication{SandboxID: sb.ID, InstanceID: sb.InstanceID, CheckpointID: "held", Plan: []byte("frozen")}).Next(time.Now().UnixMilli(), 0, 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if err = o.st.PublishLive(ctx, p, types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: "file://held.sandbox"}); err != nil {
		t.Fatal(err)
	}
	l, err := o.st.ReserveLive(ctx, p, "whole", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	l.Boot, l.Invocation, l.PID, l.StartTicks = "boot", "active", 43, 1
	if err = o.st.IdentifyLive(ctx, l); err != nil {
		t.Fatal(err)
	}
	if err = o.st.AdmitLive(ctx, l); err != nil {
		t.Fatal(err)
	}
	if err = o.st.WithdrawLive(ctx, p, types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: "file://held.sandbox"}); err != nil {
		t.Fatal(err)
	}
	before, err := o.ListCheckpoints(ctx, key, sb.ID)
	if err != nil || len(before) != 2 {
		t.Fatal("before", before, err)
	}
	// The admitted reader stays visible on both sides of the transition.
	var callers, ready sync.WaitGroup
	start := make(chan struct{})
	for range 32 {
		ready.Add(1)
		callers.Go(func() {
			ready.Done()
			<-start
			for range 5 {
				rows, e := o.ListCheckpoints(ctx, key, sb.ID)
				found := false
				for _, r := range rows {
					if r.CheckpointID == "held" && r.LiveSessions == 1 {
						found = true
					}
				}
				if e != nil || !found {
					t.Error("lost admitted reader", rows, e)
					return
				}
			}
		})
	}
	ready.Wait()
	close(start)
	ok, err := o.st.BeginSandboxDelete(ctx, sb)
	callers.Wait()
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	for _, enabled := range []bool{true, false} {
		o.cfg.Checkpoint.LiveListen.Enabled = enabled
		after, err := o.ListCheckpoints(ctx, key, sb.ID)
		if err != nil || len(after) != 1 || after[0].CheckpointID != "held" || !after[0].Deleting || after[0].DeletingAt == 0 || after[0].LiveSessions != 1 {
			t.Fatal("draining", enabled, after, err)
		}
	}
	if removed, err := o.st.FinishLive(ctx, l); err != nil || !removed {
		t.Fatal(removed, err)
	}
	o.cfg.Checkpoint.LiveListen.Enabled = true
	if after, err := o.ListCheckpoints(ctx, key, sb.ID); err != nil || len(after) != 0 {
		t.Fatal("after last release", after, err)
	}
}

func TestLiveFirstImportRetriesAfterRunnerShortage(t *testing.T) {
	ctx := t.Context()
	dir, err := os.MkdirTemp("", "live-pool-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	o := migrationOrchestrator(t, dir, []byte("runtime"))
	sb := migrationSandbox(t, dir, "short", strings.Repeat("a", 64), "")
	runDir := sb.RunDir
	sb.RunDir = ""
	ref := manifest.NewLiveObjectRef([32]byte{3}).String()
	sb.ResumeSource = types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: ref}
	sb.Import = &types.ImportState{Imported: true, Original: sb.ResumeSource, Root: &livesource.Source{Route: livesource.Route{ExportID: "50000000-0000-4000-8000-000000000000", Address: "localhost:1"}, Refs: []string{ref}}}
	if err = o.st.Put(ctx, sb); err != nil {
		t.Fatal(err)
	}
	begin := func() {
		if _, ok, e := o.st.BeginResume(ctx, sb.ID, nil, 0, types.LaunchCold, runDir, "", ""); e != nil || !ok {
			t.Fatal("resume", ok, e)
		}
		sb, err = o.st.Get(ctx, sb.ID)
		if err != nil || sb == nil || !sb.Import.FirstLiveImport() {
			t.Fatal("import lost", err)
		}
	}
	begin()
	limit := 1
	pool := &runPool{capacity: &limit, runs: &runIndex{}}
	o.runnerPool = &runPools{pools: []*runPool{pool}}
	occupied := pool.runs.reserve(pool)
	if occupied == nil {
		t.Fatal("failed to reserve sole slot")
	}
	attempt := &launchAttempt{sid: sb.ID, kind: launchResume, ctx: ctx}
	err = o.launchArtifactSandbox(ctx, attempt, sb, types.TemplateID{}, &launchPreparation{})
	if err == nil || !strings.Contains(err.Error(), "no runner supply") || sb.RunID != "" {
		t.Fatal("expected pre-assignment shortage", err)
	}
	if err = o.rollbackLaunch(attempt, sb, failedFirstLiveImport(sb, err)); err != nil {
		t.Fatal(err)
	}
	saved, err := o.st.Get(ctx, sb.ID)
	if err != nil || saved.State != types.StatePaused || saved.InstanceID != sb.InstanceID || saved.ResumeSource != sb.ResumeSource || saved.RunID != "" || saved.DeadRunID != "" {
		t.Fatal("temporary shortage consumed first import", err)
	}
	occupied.release()
	begin()
	if ok, e := o.st.BindStartingRunner(ctx, sb.ID, "retry"); e != nil || !ok {
		t.Fatal("retry", ok, e)
	}
}

func TestLiveListWhileLastReaderExits(t *testing.T) {
	f, p, root := retainedLiveFixture(t, false)
	o, ctx := f.o, t.Context()
	o.cfg.Checkpoint.LiveListen.Enabled = true
	l, err := o.st.ReserveLive(ctx, p, "whole", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	l.Boot, l.Invocation, l.PID, l.StartTicks = "boot", "reader", 42, 1
	if err = o.st.IdentifyLive(ctx, l); err != nil {
		t.Fatal(err)
	}
	if err = o.st.AdmitLive(ctx, l); err != nil {
		t.Fatal(err)
	}
	if err = o.st.WithdrawLive(ctx, p, root); err != nil {
		t.Fatal(err)
	}
	if ok, err := o.st.DeleteCheckpoint(ctx, p.SandboxID, p.CheckpointID); err != nil || !ok {
		t.Fatal(ok, err)
	}
	check := func() int {
		rows, e := o.ListCheckpoints(ctx, f.apiKey, p.SandboxID)
		if e != nil || len(rows) > 1 || len(rows) == 1 && (!rows[0].Deleting || rows[0].LiveSessions != 1 || rows[0].CheckpointID != p.CheckpointID) {
			t.Error("inconsistent draining row", rows, e)
		}
		return len(rows)
	}
	if check() != 1 {
		t.Fatal("reader missing")
	}
	var pending, ready sync.WaitGroup
	start := make(chan struct{})
	for range 32 {
		ready.Add(1)
		pending.Go(func() {
			ready.Done()
			<-start
			for range 5 {
				check()
			}
		})
	}
	ready.Wait()
	close(start)
	removed, err := o.st.FinishLive(ctx, l)
	pending.Wait()
	if err != nil || !removed || check() != 0 {
		t.Fatal("last reader", err)
	}
}
