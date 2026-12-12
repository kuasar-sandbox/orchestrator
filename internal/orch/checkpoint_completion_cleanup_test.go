package orch

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

func TestOnlineCleanupObservesGroupCompletionAfterRuntimeForgotten(t *testing.T) {
	for _, duringSelection := range []bool{false, true} {
		t.Run(fmt.Sprint(duringSelection), func(t *testing.T) { testOnlineCleanupAfterRuntimeForgotten(t, duringSelection) })
	}
}

func testOnlineCleanupAfterRuntimeForgotten(t *testing.T, duringSelection bool) {
	ctx := context.Background()
	f := newDiskCheckpointFixture(t, "completion-after-retirement")
	stopRetirementWorkers(t, f.o)
	m := retiredTestOwnership(t, f)
	p := startCheckpointHolder(t, f, m, true)
	memory, err := p.accounts.objects.Read(m.MemoryID)
	if err != nil {
		t.Fatal(err)
	}
	var frozen memorycheckpoint.FrozenObject
	if err = json.Unmarshal(memory.Origin.Descriptor, &frozen); err != nil {
		t.Fatal(err)
	}
	gid := memory.Owner
	dir := filepath.Join(f.sb.BaseDir, "checkpoint")
	g := checkpoint.Manifest{Version: 1, ID: gid, CheckpointID: m.RetirementCheckpointID, Generation: sandboxfile.NewFrozenGeneration(), SandboxRef: checkpointSandboxRef, SnapshotRef: checkpointSnapshotRef,
		DirectoryIdentity: "directory", Producer: frozen.Producer, RuntimeClientID: frozen.SourceClientID, Capture: frozen.Capture, Memory: &memory,
		Disks: []checkpoint.Disk{{ID: checkpoint.DiskID(gid, "root"), Name: "root", Role: "overlay", Generation: 1, Info: diffstore.Info{DiffID: "root", BaseID: "base", LogicalSize: 4096}, Data: checkpoint.FileIdentity{Inode: 1}}}}
	if err = checkpoint.Commit(dir, g); err != nil {
		t.Fatal(err)
	}
	if err = g.EnsureMembers(dir); err != nil {
		t.Fatal(err)
	}
	version := checkpoint.DiskVersion{Version: 1, GroupID: gid, DiffID: "root", CheckpointID: g.CheckpointID, Generation: 1}
	proof, _ := json.Marshal(version)
	if err = p.accounts.objects.Commit(g.Disks[0].ID, gid, holder.Completion{Ref: version.Ref(), Evidence: proof}); err != nil {
		t.Fatal(err)
	}
	if err = p.accounts.objects.Update(gid, gid, func(r *holder.Record) error { r.ExecutionRetired = true; return nil }); err != nil {
		t.Fatal(err)
	}
	m.Role, m.GroupID = store.RunRoleCheckpointHolder, gid
	if err = f.o.saveRunOwnership(ctx, m); err != nil {
		t.Fatal(err)
	}
	f.sb.RunID = "sr-00000000-0000-7000-8000-000000000999"
	f.sb.State = types.StateRunning
	f.sb.ResumeSource = types.ResumeSource{Kind: types.ResumeSourceSnapshot, Ref: checkpointSnapshotRef, SandboxRef: checkpointSandboxRef}
	if err = f.o.st.Put(ctx, f.sb); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(t.TempDir(), "local")
	keep, _ := json.Marshal([]ctl.DiffCheckpointRef{{DiffID: "root", ID: "C1"}})
	checkpointCleanupTool(t, f.o, fmt.Sprintf("if [ -f '%s' ]; then printf '[]\n'; else printf '%%s\n' '%s'; fi\n", marker, keep))
	inspected := filepath.Join(t.TempDir(), "inspected")
	continueSelection := filepath.Join(t.TempDir(), "continue")
	if duringSelection {
		checkpointCleanupTool(t, f.o, fmt.Sprintf("if [ -f '%s' ]; then printf '[]\n'; else printf '%%s\n' '%s'; touch '%s'; while [ ! -f '%s' ]; do sleep 0.01; done; fi\n", marker, keep, inspected, continueSelection))
		defer os.WriteFile(continueSelection, nil, 0600)
	}
	peer := serveDiskCheckpointPeer(t, f.sb)
	peer.setup([]ctl.DiffCheckpointRef{{DiffID: "root", ID: "C1"}}, false, false)
	diskCheckpointReleaseLifecycle(t, f.o)
	wait := func(want func() bool) {
		t.Helper()
		deadline := time.Now().Add(8 * time.Second)
		for !want() {
			if time.Now().After(deadline) {
				peer.mu.Lock()
				lists, deletes, refs := peer.lists, len(peer.deletes), len(peer.refs)
				peer.mu.Unlock()
				octx := f.o.launchContext()
				t.Fatalf("completion wait: lists=%d deletes=%d refs=%d context=%v", lists, deletes, refs, octx.Err())
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	calls := func(n int) bool {
		peer.mu.Lock()
		defer peer.mu.Unlock()
		return peer.lists >= n
	}
	if duringSelection {
		if _, err = p.accounts.state.EndClient(p.accounts.runtime.ClientID); err != nil {
			t.Fatal(err)
		}
		record, err := f.o.readRunCapture(ctx, m)
		if err != nil {
			t.Fatal(err)
		}
		if err = f.o.releaseRetiredRun(ctx, m, record); err != nil {
			t.Fatal(err)
		}
		f.o.requestDiskCheckpointRelease(f.sb.ID)
		wait(func() bool { _, err := os.Stat(inspected); return err == nil })
		// The selector already observed pending memory and emitted C1. Complete
		// H2 before that old selection returns to the online worker.
		if err = os.WriteFile(marker, nil, 0600); err != nil {
			t.Fatal(err)
		}
		if _, err = fmt.Fprintln(p.in, "save"); err != nil {
			t.Fatal(err)
		}
		if err = p.wait(); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(continueSelection, nil, 0600); err != nil {
			t.Fatal(err)
		}
		wait(func() bool { peer.mu.Lock(); defer peer.mu.Unlock(); return peer.lists >= 2 && len(peer.refs) == 0 })
		waitDiskCheckpointRelease(t, f.o, f.sb.ID)
		return
	}
	f.o.requestDiskCheckpointRelease(f.sb.ID)
	wait(func() bool { return calls(1) })
	if _, err = p.accounts.state.EndClient(p.accounts.runtime.ClientID); err != nil {
		t.Fatal(err)
	}
	if err = f.o.reconcileRetiredRun(ctx, m); err != nil {
		t.Fatal(err)
	}
	wait(func() bool { return calls(2) })
	if _, found, err := f.o.st.RunPoolOwnership(ctx, m.RunID); err != nil || found {
		t.Fatalf("runtime cleanup waited for memory: %v %v", found, err)
	}
	state, err := g.State(dir)
	if err != nil || !state.DisksLocal || state.AllLocal || !state.Readable {
		t.Fatalf("expected disk-local memory-pending group: %+v %v", state, err)
	}
	peer.mu.Lock()
	kept := len(peer.refs) == 1
	before := peer.lists
	peer.mu.Unlock()
	if !kept {
		t.Fatal("C1 released before C2 memory completion")
	}
	if err = os.WriteFile(marker, []byte("ready"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = fmt.Fprintln(p.in, "save"); err != nil {
		t.Fatal(err)
	}
	if err = p.wait(); err != nil {
		t.Fatal(err)
	}
	state, err = g.State(dir)
	if err != nil || !state.AllLocal {
		t.Fatalf("group did not complete: %+v %v", state, err)
	}
	// No subsequent launch, export, Pause or explicit refresh supplies a trigger.
	wait(func() bool { peer.mu.Lock(); defer peer.mu.Unlock(); return peer.lists > before && len(peer.refs) == 0 })
	waitDiskCheckpointRelease(t, f.o, f.sb.ID)
}
