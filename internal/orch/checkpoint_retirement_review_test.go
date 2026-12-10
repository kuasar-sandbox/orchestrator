package orch

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

func TestDeadProducerBeforeExecutionFenceRecoversCapture(t *testing.T) {
	for _, available := range []bool{true, false} {
		name := "lost"
		if available {
			name = "available"
		}
		t.Run(name, func(t *testing.T) {
			f := pendingPauseFixture(t)
			stopRetirementWorkers(t, f.o)
			m := retiredTestOwnership(t, f)
			child := exec.Command("sleep", "30")
			if err := child.Start(); err != nil {
				t.Fatal(err)
			}
			defer child.Process.Kill()
			producer, err := resource.IdentifyProcess(child.Process.Pid)
			if err != nil {
				t.Fatal(err)
			}
			peer, err := resource.IdentifyProcess(os.Getpid())
			if err != nil {
				t.Fatal(err)
			}
			owner, _ := resource.NewClientID()
			frozen := memorycheckpoint.FrozenObject{
				Descriptor: memorycheckpoint.Descriptor{Version: 1, MemoryID: m.MemoryID, CheckpointID: m.RetirementCheckpointID, Size: 4096, MapRef: "file://map@digest:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
				Producer:   producer, Inode: 1, Captured: true, SnapshotRef: checkpointSnapshotRef, SandboxRef: checkpointSandboxRef,
				Capture: memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: f.sb.ID, InstanceID: f.sb.InstanceID, RunID: m.RunID}, OperationID: m.RetirementOperationID},
			}
			raw, err := json.Marshal(frozen)
			if err != nil {
				t.Fatal(err)
			}
			objects, err := holder.NewStore(filepath.Join(m.RetirementBaseDir, "checkpoint"))
			if err != nil {
				t.Fatal(err)
			}
			r := holder.Record{Version: holder.Version, ID: m.MemoryID, Owner: owner, Origin: holder.Origin{Kind: "memfd", Ref: m.MemoryID, Descriptor: raw}, Metadata: &holder.Metadata{Role: "memory", Entry: "memory", Size: 4096, PayloadSize: 4096}}
			if available {
				r.Provider = &holder.Provider{Ref: "@kuasar.holder." + owner, Peer: &peer}
			}
			if err = objects.Create(r); err != nil {
				t.Fatal(err)
			}
			if changed, err := f.o.st.SetPausing(context.Background(), f.sb.ID, f.sb.RunID, true); err != nil || !changed {
				t.Fatalf("%v %v", changed, err)
			}
			before, err := f.o.recoverRunCapture(context.Background(), m)
			if err != nil || before.RuntimeRetired {
				t.Fatalf("living producer fenced: %+v %v", before, err)
			}
			if err = child.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			child.Wait()
			err = f.o.reconcileRetiredRun(context.Background(), m)
			if err != nil && !errors.Is(err, errRetirementPending) {
				t.Fatal(err)
			}
			current, err := f.o.st.Get(context.Background(), f.sb.ID)
			if err != nil {
				t.Fatal(err)
			}
			if available {
				if current.State != types.StatePaused || current.ResumeSource.Ref != checkpointSnapshotRef {
					t.Fatalf("valid independent source not recovered: %+v", current)
				}
			} else if current.State != types.StateDead || current.ResumeSource.Ref == checkpointSnapshotRef {
				t.Fatalf("lost source promoted or dead execution revived: %+v", current)
			}
			after, err := objects.Read(r.ID)
			if err != nil || !after.ExecutionRetired {
				t.Fatalf("execution fence not committed: %+v %v", after, err)
			}
			_, stops := f.lc.stopSnapshot()
			if stops == 0 {
				t.Fatal("exact run was not fenced")
			}
		})
	}
}
