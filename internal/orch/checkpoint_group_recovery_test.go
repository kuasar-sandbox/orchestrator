package orch

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/kuasar-sandbox/orchestrator/internal/store"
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
	if err != nil || !found || recovered.Role != store.RunRoleMemoryHolder || recovered.GroupID != id {
		t.Fatalf("startup role lost group: %+v %v", recovered, err)
	}
	first := runRetirementEvent(recovered)
	// Repeated startup must give a reconnecting parent the same event identity.
	if err := f.o.restoreResourcePlacements(ctx, nil); err != nil {
		t.Fatal(err)
	}
	again, _, _ := f.o.st.RunPoolOwnership(ctx, m.RunID)
	if got := runRetirementEvent(again); got != first {
		t.Fatalf("retirement event changed: %+v -> %+v", first, got)
	}
}
