package orch

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/kuasar-sandbox/orchestrator/internal/config"
	"github.com/kuasar-sandbox/orchestrator/internal/nodectl"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"os"
	"path/filepath"
	"testing"
)

type retirementAccounts struct {
	state   *nodectl.State
	server  *nodectl.Server
	runtime nodectl.Reservation
	child   resource.ClientAccount
	objects *holder.Store
	socket  string
}

func newRetirementAccounts(t *testing.T, f sandboxFinalizerFixture, m store.RunPoolOwnership) retirementAccounts {
	t.Helper()
	state := nodectl.NewState(8<<30, 8000, 0, 0, nodectl.Watermarks{LowFactor: .7, HighFactor: .85, EmergencyFactor: .05, StartupFactor: .5})
	socket := filepath.Join(shortOrchestratorTestDir(t), "r.sock")
	server := &nodectl.Server{Path: socket, State: state, Inventory: &nodectl.Inventory{ControllerSocket: socket, Pool: state.AllocatablePool}}
	if err := server.Listen(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Stop(); server.Owner.Close() })
	f.o.cfg.ResourceListen = &config.ResourceListenConfig{Enabled: true}
	f.o.memoryPressure.Store(&nodePressureController{state: state, admission: nodectl.NewAdmissionController(nodectl.AdmissionPolicy{})})
	process, err := resource.IdentifyProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	rid, _ := resource.NewClientID()
	hid, _ := resource.NewClientID()
	if _, err := state.ReservePlacement(f.sb.ID, m.RunID, nodectl.Resources{MemoryBytes: 1 << 30, CPUMilli: 1000}, nodectl.OperationCreate, "", nil); err != nil {
		t.Fatal(err)
	}
	runtime, _, err := state.Admit(nodectl.AdmitSpec{ClientID: rid, Process: process, SandboxID: f.sb.ID, PeerPID: process.PID, Token: "source-token", Capacity: nodectl.Resources{MemoryBytes: 1 << 30, CPUMilli: 1000}, InitialBudget: 256 << 20, ConfiguredAllocatable: nodectl.Resources{MemoryBytes: 128 << 20, CPUMilli: 500}, LeasePath: resource.InstanceLeasePath(socket, rid), ClientFeatures: []string{resource.FeatureClientInstances}})
	if err != nil {
		t.Fatal(err)
	}
	child := resource.ClientAccount{ClientID: hid, SandboxID: f.sb.ID, Role: resource.RoleHolder, Phase: resource.PhasePending, Pool: "default", Revision: 1, Process: process, LeasePath: resource.InstanceLeasePath(socket, hid), SourceClientID: rid}
	if _, err = state.RegisterHolder(child, "holder-token", nil); err != nil {
		t.Fatal(err)
	}
	objects, err := holder.NewStore(filepath.Join(f.sb.BaseDir, "checkpoint"))
	if err != nil {
		t.Fatal(err)
	}
	frozen := memorycheckpoint.FrozenObject{Descriptor: memorycheckpoint.Descriptor{Version: 1, MemoryID: m.MemoryID, CheckpointID: m.RetirementCheckpointID, Size: 4096, MapRef: "file://capture.map@digest:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}, Producer: process, Inode: 1, Captured: true, SnapshotRef: checkpointSnapshotRef, SandboxRef: checkpointSandboxRef, SourceClientID: rid, ControllerSocket: socket, Capture: memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: f.sb.ID, InstanceID: f.sb.InstanceID, RunID: m.RunID}, OperationID: m.RetirementOperationID}}
	if err = frozen.Validate(); err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(frozen)
	if err != nil {
		t.Fatal(err)
	}
	if err = objects.Create(holder.Record{Version: holder.Version, ID: m.MemoryID, Owner: hid, Origin: holder.Origin{Kind: "memfd", Ref: m.MemoryID, Descriptor: encoded}, Metadata: &holder.Metadata{Role: "memory", Entry: "memory", Size: 4096, PayloadSize: 4096}}); err != nil {
		t.Fatal(err)
	}
	return retirementAccounts{state, server, runtime, child, objects, socket}
}

func (a retirementAccounts) split(t *testing.T, m store.RunPoolOwnership) {
	t.Helper()
	if _, err := a.state.SplitMemory(a.runtime.Token, a.child.ClientID, a.runtime.Revision); err != nil {
		t.Fatal(err)
	}
	if err := a.objects.Update(m.MemoryID, a.child.ClientID, func(r *holder.Record) error { r.ExecutionRetired = true; return nil }); err != nil {
		t.Fatal(err)
	}
}

func TestPendingHolderRetirementReleasesPlacementBeforeMemorySave(t *testing.T) {
	f := pendingPauseFixture(t)
	stopRetirementWorkers(t, f.o)
	m := retiredTestOwnership(t, f)
	a := newRetirementAccounts(t, f, m)
	capacity := nodectl.Resources{MemoryBytes: 1 << 30, CPUMilli: 1000}
	event := runRetirementEvent(m)
	if _, err := f.o.RunRetirementRole(context.Background(), runKindSandbox, m.RunID, &event); !errors.Is(err, errCaptureOutcomePending) && !errors.Is(err, errRetirementPending) {
		t.Fatalf("unretired execution accepted: %v", err)
	}
	a.split(t, m)
	if err := f.o.reconcileRetiredRun(context.Background(), m); !errors.Is(err, errRetirementPending) {
		t.Fatalf("physical cleanup should remain pending: %v", err)
	}
	if record, _ := a.objects.Read(m.MemoryID); record.Complete {
		t.Fatal("test waited for localization")
	}
	if got := a.state.ResourceSnapshot(); got.Reserved.MemoryBytes != 256<<20 || got.Reserved.CPUMilli != 0 {
		t.Fatalf("split charge: %+v", got)
	}
	if _, err := a.state.ReservePlacement(f.sb.ID, "successor", capacity, nodectl.OperationRecovery, "", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := f.o.RunRetirementRole(context.Background(), runKindSandbox, m.RunID, &event); err != nil {
		t.Fatal(err)
	}
	if _, err := a.state.ReservePlacement(f.sb.ID, "unexpected-third-run", capacity, nodectl.OperationRecovery, "", nil); err == nil {
		t.Fatal("old ACK removed successor placement")
	}
	if _, err := a.state.EndClient(a.runtime.ClientID); err != nil {
		t.Fatal(err)
	}
	record, err := f.o.readRunCapture(context.Background(), m)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.o.releaseRetiredRun(context.Background(), m, record); err != nil {
		t.Fatal(err)
	}
	h, found := a.state.ClientSnapshot(a.child.ClientID)
	if !found || h.ReservationMemory != 256<<20 {
		t.Fatal("R cleanup settled independent holder")
	}
	if _, found, err := f.o.st.RunPoolOwnership(context.Background(), m.RunID); err != nil || found {
		t.Fatalf("R ownership remains: %v %v", found, err)
	}
}

func TestDeletingCheckpointWaitsForResourceControllerDuringStartup(t *testing.T) {
	for _, hasRecord := range []bool{false, true} {
		name := "unaccepted capture intent"
		if hasRecord {
			name = "released capture"
		}
		t.Run(name, func(t *testing.T) {
			f := pendingPauseFixture(t)
			stopRetirementWorkers(t, f.o)
			f.o.cfg.ResourceListen = &config.ResourceListenConfig{Enabled: true}
			m := retiredTestOwnership(t, f)
			if hasRecord {
				w := testCaptureRecord(t, f, m, func(r *memorycheckpoint.CaptureRecord) {
					r.FileReady, r.RAMReleased, r.PayloadRef = true, true, "payload.memory"
				})
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				m.Role, m.MemoryID, m.MemoryEpoch = "", "", 0
				if err := f.o.saveRunOwnership(context.Background(), m); err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(filepath.Join(f.sb.BaseDir, "checkpoint"), 0700); err != nil {
					t.Fatal(err)
				}
			}
			beginDeletingForTest(t, f)
			// Conductor calls this before StartResourceController. Unavailable
			// accounting must leave a retry owner, not prevent conductor startup.
			if err := f.o.ReconcileSandboxes(context.Background()); err != nil {
				t.Fatalf("startup was blocked before controller could start: %v", err)
			}
			if row, err := f.o.st.Get(context.Background(), f.sb.ID); err != nil || row == nil || row.State != types.StateDeleting {
				t.Fatalf("controller-unavailable cleanup lost deleting owner: %+v %v", row, err)
			}
			if owner, found, err := f.o.st.RunPoolOwnership(context.Background(), m.RunID); err != nil || !found || owner.RetirementOperationID != m.RetirementOperationID {
				t.Fatalf("controller-unavailable cleanup lost capture intent: %+v %v", owner, err)
			}
			if _, err := os.Stat(f.sb.BaseDir); err != nil {
				t.Fatalf("controller-unavailable cleanup removed source: %v", err)
			}
			attachPressure(t, f.o)
			if err := f.o.finalizeSandboxDeleteOnce(context.Background(), f.sb.ID); err != nil {
				t.Fatalf("ready-controller retry failed: %v", err)
			}
			if row, err := f.o.st.Get(context.Background(), f.sb.ID); err != nil || row != nil {
				t.Fatalf("ready-controller retry retained deleting row: %+v %v", row, err)
			}
			if _, found, err := f.o.st.RunPoolOwnership(context.Background(), m.RunID); err != nil || found {
				t.Fatalf("ready-controller retry retained holder: %v %v", found, err)
			}
		})
	}
}
