package orch

import (
	"context"
	"errors"
	"fmt"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"golang.org/x/sys/unix"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

func TestStartupRetainsCommittedGroupBeforeMembersAndReplaysExactIdentity(t *testing.T) {
	ctx := context.Background()
	f := pendingPauseFixture(t)
	stopRetirementWorkers(t, f.o)
	m := retiredTestOwnership(t, f)
	m.Role, m.MemoryID, m.MemoryEpoch, m.GroupID = "", "", 0, ""
	if err := f.o.saveRunOwnership(ctx, m); err != nil {
		t.Fatal(err)
	}
	id, _ := resource.NewClientID()
	process, _ := resource.IdentifyProcess(os.Getpid())
	g := checkpoint.Manifest{Version: 1, ID: id, CheckpointID: m.RetirementCheckpointID, Generation: sandboxfile.NewFrozenGeneration(), SandboxRef: checkpointSandboxRef,
		DirectoryIdentity: "directory", Producer: process, Capture: memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: m.TaskID, InstanceID: m.RetirementInstanceID, RunID: m.RunID}, OperationID: m.RetirementOperationID},
		Disks: []checkpoint.Disk{{ID: checkpoint.DiskID(id, "root"), Name: "root", Role: "overlay", Generation: 1, Info: diffstore.Info{DiffID: "root", BaseID: "base", LogicalSize: 4096}, Data: checkpoint.FileIdentity{Inode: 1}}}}
	dir := filepath.Join(m.RetirementBaseDir, "checkpoint")
	if err := checkpoint.Commit(dir, g); err != nil {
		t.Fatal(err)
	}
	for _, restart := range []bool{false, true} {
		if restart {
			if err := f.o.restoreResourcePlacements(ctx, nil); err != nil {
				t.Fatal(err)
			}
		}
		c, err := f.o.readRunCapture(ctx, m)
		if err != nil || c == nil || !c.Committed || c.GroupID != id || c.FileReady {
			t.Fatalf("commit lost across recovery: %+v %v", c, err)
		}
		saved, found, err := f.o.st.RunPoolOwnership(ctx, m.RunID)
		if err != nil || !found || saved.RetirementOperationID != m.RetirementOperationID {
			t.Fatalf("intent lost: %+v %v", saved, err)
		}
	}
	if err := g.EnsureMembers(dir); err != nil {
		t.Fatal(err)
	}
	records, _ := holder.NewStore(dir)
	if err := records.Update(id, id, func(r *holder.Record) error { r.ExecutionRetired = true; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := f.o.restoreResourcePlacements(ctx, nil); err != nil {
		t.Fatal(err)
	}
	recovered, found, err := f.o.st.RunPoolOwnership(ctx, m.RunID)
	if err != nil || !found || recovered.Role != store.RunRoleCheckpointHolder || recovered.GroupID != id || !recovered.ValidCaptureHolder() {
		t.Fatalf("startup role lost group: %+v %v", recovered, err)
	}
	first := runRetirementEvent(recovered)
	if !first.Valid() || first.MemoryID != "" {
		t.Fatalf("invalid disk-only retirement event: %+v", first)
	}
	// Repeated startup must give a reconnecting parent the same event identity.
	if err := f.o.restoreResourcePlacements(ctx, nil); err != nil {
		t.Fatal(err)
	}
	again, _, _ := f.o.st.RunPoolOwnership(ctx, m.RunID)
	if got := runRetirementEvent(again); got != first {
		t.Fatalf("retirement event changed: %+v -> %+v", first, got)
	}
}

func TestManagedDiskRecoveryCompletesPauseBeforeConsumerOpen(t *testing.T) {
	for _, scenario := range []struct{ encrypted, stale bool }{{false, false}, {true, false}, {true, true}} {
		encrypted, stale := scenario.encrypted, scenario.stale
		t.Run(fmt.Sprintf("encrypted=%t/stale=%t", encrypted, stale), func(t *testing.T) {
			ctx := context.Background()
			f := pendingPauseFixture(t)
			stopRetirementWorkers(t, f.o)
			m := retiredTestOwnership(t, f)
			m.Role, m.MemoryID, m.MemoryEpoch, m.GroupID = "", "", 0, ""
			m.RetainCheckpoint = true
			if err := f.o.saveRunOwnership(ctx, m); err != nil {
				t.Fatal(err)
			}
			dir := filepath.Join(m.RetirementBaseDir, "checkpoint")
			if err := os.MkdirAll(filepath.Join(dir, "diffs"), 0700); err != nil {
				t.Fatal(err)
			}
			opts := diffstore.Options{DiffID: "root", BaseID: "base", LogicalSize: 4096}
			if encrypted {
				opts.Key = &[32]byte{1, 2, 3}
			}
			disk, err := diffstore.Create(filepath.Join(dir, "diffs", "root.diff"), opts)
			if err != nil {
				t.Fatal(err)
			}
			defer disk.Close()
			if err = disk.Checkpoint(ctx, m.RetirementCheckpointID); err != nil {
				t.Fatal(err)
			}
			view, err := disk.Export(ctx, m.RetirementCheckpointID)
			if err != nil {
				t.Fatal(err)
			}
			generation := view.FrozenGeneration()
			if stale {
				generation++
			}
			view.Close()
			info := disk.Info()
			disk.Close()
			id, _ := resource.NewClientID()
			process, _ := resource.IdentifyProcess(os.Getpid())
			g := checkpoint.Manifest{Version: 1, ID: id, CheckpointID: m.RetirementCheckpointID, Generation: sandboxfile.NewFrozenGeneration(), SandboxRef: checkpointSandboxRef, DirectoryIdentity: "directory", Producer: process,
				Capture: memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: m.TaskID, InstanceID: m.RetirementInstanceID, RunID: m.RunID}, OperationID: m.RetirementOperationID},
				Disks:   []checkpoint.Disk{{ID: checkpoint.DiskID(id, "root"), Name: "root", Role: "overlay", Generation: generation, Info: info, Data: checkpoint.FileIdentity{Inode: 1}}}}
			if err = checkpoint.Commit(dir, g); err != nil {
				t.Fatal(err)
			}
			if err = g.EnsureMembers(dir); err != nil {
				t.Fatal(err)
			}
			records, _ := holder.NewStore(dir)
			if err = records.Update(id, id, func(r *holder.Record) error { r.ExecutionRetired = true; return nil }); err != nil {
				t.Fatal(err)
			}
			if changed, err := f.o.st.SetPausing(ctx, f.sb.ID, f.sb.RunID, true); err != nil || !changed {
				t.Fatalf("prepare: %v %v", changed, err)
			}
			if encrypted {
				// A conductor without the local key must keep this exact attempt pending.
				if _, err = f.o.readRunCapture(ctx, m); !errors.Is(err, errCaptureOutcomePending) || !errors.Is(err, diffstore.ErrEncryptionRequired) {
					t.Fatalf("keyless recovery was admitted: %v", err)
				}
				key := *opts.Key
				codec, err := crypto.NewTarStreamCodec(key)
				if err != nil {
					t.Fatal(err)
				}
				access, err := artifact.NewProcessStorageWithLocalAccess(nil, func() ([32]byte, error) { return key, nil }, codec, true)
				if err != nil {
					t.Fatal(err)
				}
				defer access.Close()
				// The configured storage owner verifies via OpenExport, without any consumer open.
				tasks, cleanup, err := access.HolderCheckpointTasks(ctx, dir, id, id, "local", artifact.CheckpointInputs{})
				if stale {
					if cleanup != nil {
						cleanup()
					}
					if !errors.Is(err, holder.ErrConflict) {
						t.Fatalf("stale encrypted generation accepted: %v", err)
					}
					member, err := records.Read(g.Disks[0].ID)
					if err != nil || member.Complete {
						t.Fatalf("stale completion persisted: %+v %v", member, err)
					}
					current, err := f.o.st.Get(ctx, f.sb.ID)
					if err != nil || current.State != types.StatePausing {
						t.Fatalf("stale capture committed: %+v %v", current, err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				defer cleanup()
				if len(tasks) != 1 || !tasks[0].Record.Complete {
					t.Fatal("owner did not recover the exact encrypted version")
				}
			}
			// No consumer opens the group after the Holder's missing completion.
			if err = f.o.reconcileRetiredRun(ctx, m); !errors.Is(err, errRetirementPending) {
				t.Fatalf("reconcile: %v", err)
			}
			current, err := f.o.st.Get(ctx, f.sb.ID)
			if err != nil || current.State != types.StatePaused || current.ResumeSource.Kind != types.ResumeSourceSandbox || current.ResumeSource.Ref != checkpointSandboxRef {
				t.Fatalf("recovered pause: %+v %v", current, err)
			}
			member, err := records.Read(g.Disks[0].ID)
			if err != nil || !member.Complete {
				t.Fatalf("exact completion not repaired: %+v %v", member, err)
			}
			saved, _, err := f.o.st.RunPoolOwnership(ctx, m.RunID)
			if err != nil || !saved.ValidCaptureHolder() || saved.GroupID != id || saved.MemoryID != "" {
				t.Fatalf("disk-only ownership: %+v %v", saved, err)
			}
			if encrypted {
				v, err := diffstore.OpenExport(ctx, filepath.Join(dir, "diffs", "root.diff"), m.RetirementCheckpointID, nil)
				if v != nil {
					v.Close()
				}
				if !errors.Is(err, diffstore.ErrEncryptionRequired) {
					t.Fatalf("metadata recovery bypassed payload key: %v", err)
				}
			}
		})
	}
}

func TestConcurrentManagedRecoveryNeverCommitsUnreadableCapture(t *testing.T) {
	for _, saved := range []bool{false, true} {
		t.Run(fmt.Sprint(saved), func(t *testing.T) {
			ctx := context.Background()
			f := pendingPauseFixture(t)
			stopRetirementWorkers(t, f.o)
			m := retiredTestOwnership(t, f)
			m.Role, m.MemoryID, m.MemoryEpoch, m.GroupID = "", "", 0, ""
			if err := f.o.saveRunOwnership(ctx, m); err != nil {
				t.Fatal(err)
			}
			dir := filepath.Join(m.RetirementBaseDir, "checkpoint")
			if err := os.MkdirAll(filepath.Join(dir, "diffs"), 0700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, "diffs", "root.diff")
			disk, err := diffstore.Create(path, diffstore.Options{DiffID: "root", BaseID: "base", LogicalSize: 4096})
			if err != nil {
				t.Fatal(err)
			}
			generation := uint64(1)
			if saved {
				if err = disk.Checkpoint(ctx, m.RetirementCheckpointID); err != nil {
					t.Fatal(err)
				}
				v, err := disk.Export(ctx, m.RetirementCheckpointID)
				if err != nil {
					t.Fatal(err)
				}
				generation = v.FrozenGeneration()
				v.Close()
			}
			info := disk.Info()
			disk.Close()
			id, _ := resource.NewClientID()
			process, _ := resource.IdentifyProcess(os.Getpid())
			g := checkpoint.Manifest{Version: 1, ID: id, CheckpointID: m.RetirementCheckpointID, Generation: sandboxfile.NewFrozenGeneration(), SandboxRef: checkpointSandboxRef, DirectoryIdentity: "directory", Producer: process,
				Capture: memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: m.TaskID, InstanceID: m.RetirementInstanceID, RunID: m.RunID}, OperationID: m.RetirementOperationID},
				Disks:   []checkpoint.Disk{{ID: checkpoint.DiskID(id, "root"), Name: "root", Role: "overlay", Generation: generation, Info: info, Data: checkpoint.FileIdentity{Inode: 1}}}}
			if err = checkpoint.Commit(dir, g); err != nil {
				t.Fatal(err)
			}
			if err = g.EnsureMembers(dir); err != nil {
				t.Fatal(err)
			}
			records, _ := holder.NewStore(dir)
			if err = records.Update(id, id, func(r *holder.Record) error { r.ExecutionRetired = true; return nil }); err != nil {
				t.Fatal(err)
			}
			if changed, err := f.o.st.SetPausing(ctx, f.sb.ID, f.sb.RunID, true); err != nil || !changed {
				t.Fatalf("prepare: %v %v", changed, err)
			}
			pausing, err := f.o.st.Get(ctx, f.sb.ID)
			if err != nil {
				t.Fatal(err)
			}
			// Hold the real DIFF metadata byte while the run-end worker owns recovery.
			lock, err := os.OpenFile(path+".lock", os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			if err = unix.FcntlFlock(lock.Fd(), unix.F_OFD_SETLK, &unix.Flock_t{Type: unix.F_WRLCK, Start: 1, Len: 1}); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- f.o.reconcileRetiredRun(ctx, m) }()
			joined := false
			defer func() {
				lock.Close()
				if !joined {
					select {
					case <-done:
					case <-time.After(5 * time.Second):
						t.Error("recovery did not leave metadata wait")
					}
				}
			}()
			deadline := time.Now().Add(5 * time.Second)
			for {
				err = records.RecoverCompletion(g.Disks[0].ID, func(holder.Record) error { return nil })
				if errors.Is(err, holder.ErrInUse) {
					break
				}
				if err != nil || time.Now().After(deadline) {
					t.Fatalf("run-end did not enter recovery: %v", err)
				}
				time.Sleep(time.Millisecond)
			}
			permit := &ctl.HostRetirementPermit{OperationID: m.RetirementOperationID, CheckpointID: m.RetirementCheckpointID}
			if source, err := f.o.recoverCaptureOutcome(ctx, pausing, permit, types.ResumeSource{}, errors.New("lost CLI reply")); !errors.Is(err, errCaptureOutcomePending) || source.Valid() {
				t.Fatalf("contended capture was recovered as usable: %+v %v", source, err)
			}
			source := types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: checkpointSandboxRef}
			if changed, err := f.o.commitPausedCapture(ctx, pausing, source, ""); changed || !errors.Is(err, errCaptureOutcomePending) {
				t.Fatalf("unreadable capture committed paused: %v %v", changed, err)
			}
			current, err := f.o.st.Get(ctx, f.sb.ID)
			if err != nil || current.State != types.StatePausing {
				t.Fatalf("pending state lost: %+v %v", current, err)
			}
			lock.Close()
			select {
			case err = <-done:
				joined = true
			case <-time.After(5 * time.Second):
				t.Fatal("recovery did not finish")
			}
			if err != nil && !retirementIsPending(err) {
				t.Fatalf("run-end recovery: %v", err)
			}
			capture, err := f.o.readRunCapture(ctx, m)
			if err != nil || capture == nil || capture.FileReady != saved || capture.Lost() == saved {
				t.Fatalf("post-contention outcome: %+v %v", capture, err)
			}
			current, err = f.o.st.Get(ctx, f.sb.ID)
			if err != nil || saved && current.State != types.StatePaused || !saved && current.State == types.StatePaused {
				t.Fatalf("wrong final state: %+v %v", current, err)
			}
		})
	}
}
