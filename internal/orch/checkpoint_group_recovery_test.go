package orch

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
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
	for _, encrypted := range []bool{false, true} {
		t.Run(fmt.Sprint(encrypted), func(t *testing.T) {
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
