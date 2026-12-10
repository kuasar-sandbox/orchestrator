package orch

import (
	"context"
	"errors"
	"github.com/kuasar-sandbox/orchestrator/internal/nodectl"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"os"
	"testing"
)

func TestDeletingCheckpointWaitsForPublishedControllerInventory(t *testing.T) {
	f := pendingPauseFixture(t)
	stopRetirementWorkers(t, f.o)
	m := retiredTestOwnership(t, f)
	a := newRetirementAccounts(t, f, m)
	a.split(t, m)
	// H finished its task first. Its Q must remain while R cleanup is pending.
	if h, err := a.state.EndClient(a.child.ClientID); err != nil || h.Phase != resource.PhaseEnded || h.Memory != 256<<20 {
		t.Fatalf("early H release: %+v %v", h, err)
	}
	a.server.Stop()
	a.server.Owner.Close()
	beginDeletingForTest(t, f)
	state := nodectl.NewState(8<<30, 8000, 0, 0, nodectl.Watermarks{LowFactor: .7, HighFactor: .85, EmergencyFactor: .05, StartupFactor: .5})
	admission := nodectl.NewAdmissionController(nodectl.AdmissionPolicy{Rate: 100, Burst: 100})
	if err := f.o.ConfigureMemoryPressure(context.Background(), state, admission, nodectl.DefaultPressurePolicy()); err != nil {
		t.Fatal(err)
	}
	if state.InventoryReady() {
		t.Fatal("inventory unexpectedly ready")
	}
	if err := f.o.finalizeSandboxDeleteOnce(context.Background(), f.sb.ID); !errors.Is(err, errRetirementPending) {
		t.Fatalf("unrecovered ledger allowed deletion: %v", err)
	}
	if err := f.o.ReconcileSandboxes(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := f.o.abortCheckpointRetirement(context.Background(), f.sb, ctl.HostRetirementPermit{OperationID: m.RetirementOperationID}); !errors.Is(err, errRetirementPending) {
		t.Fatalf("rollback bypassed inventory: %v", err)
	}
	if r, err := a.objects.Read(m.MemoryID); err != nil || r.Deleting {
		t.Fatalf("pending recovery mutated content: %+v %v", r, err)
	}
	server := &nodectl.Server{Path: a.socket, State: state, Inventory: &nodectl.Inventory{ControllerSocket: a.socket, Pool: state.AllocatablePool}}
	if err := server.Listen(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Stop(); server.Owner.Close() })
	if !state.InventoryReady() {
		t.Fatal("recovery did not publish readiness")
	}
	if got := state.ResourceSnapshot().Reserved.MemoryBytes; got != 256<<20 {
		t.Fatalf("restart charge=%d", got)
	}
	if err := f.o.finalizeSandboxDeleteOnce(context.Background(), f.sb.ID); !errors.Is(err, errRetirementPending) {
		t.Fatalf("H.Q released before R cleanup: %v", err)
	}
	if _, err := state.EndClient(a.runtime.ClientID); err != nil {
		t.Fatal(err)
	}
	if h, found, err := state.ClientAccount(f.sb.ID, a.child.ClientID); err != nil || !found || h.Phase != resource.PhaseReleased {
		t.Fatalf("dependency settlement: %+v %v %v", h, found, err)
	}
	if err := f.o.finalizeSandboxDeleteOnce(context.Background(), f.sb.ID); err != nil {
		t.Fatal(err)
	}
	if row, err := f.o.st.Get(context.Background(), f.sb.ID); err != nil || row != nil {
		t.Fatalf("deleting owner remains: %+v %v", row, err)
	}
	if _, err := os.Stat(f.sb.BaseDir); !os.IsNotExist(err) {
		t.Fatalf("deleted content remains: %v", err)
	}
	// Terminal results live outside BaseDir and remain replayable after deletion.
	if h, found, err := state.ClientAccount(f.sb.ID, a.child.ClientID); err != nil || !found || h.Phase != resource.PhaseReleased {
		t.Fatalf("content deletion erased settlement: %+v %v %v", h, found, err)
	}
}
