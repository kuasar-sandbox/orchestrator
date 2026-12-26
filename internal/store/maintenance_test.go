package store

import "testing"

func TestMaintenanceLiveDependenciesAndRetiringUnits(t *testing.T) {
	st, ctx := testStore(t), t.Context()
	publication, source := liveFixture(t, st, "paused", 1)
	status := func() MaintenanceBlockers {
		b, err := st.MaintenanceBlockers(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	if b := status(); b.LivePublications != 1 || b.LiveSessions != 0 {
		t.Fatal(b)
	}
	if _, err := st.ReserveLive(ctx, publication, "whole", "", 1); err != nil {
		t.Fatal(err)
	}
	if err := st.WithdrawLive(ctx, publication, source); err != nil {
		t.Fatal(err)
	}
	if b := status(); b.LivePublications != 0 || b.LiveSessions != 1 {
		t.Fatal(b)
	}
	warm := RunPoolOwnership{RunID: "runner", Pool: "r1", ResourcePool: "p1", Kind: "sandbox", Unit: "r1.service"}
	if err := st.SaveRunPoolOwnership(ctx, warm); err != nil {
		t.Fatal(err)
	}
	if b := status(); b.OwnedRuns != 0 {
		t.Fatal(b)
	}
	warm.Role = RunRoleMemoryHolder
	if err := st.SaveRunPoolOwnership(ctx, warm); err != nil {
		t.Fatal(err)
	}
	if b := status(); b.OwnedRuns != 1 {
		t.Fatal(b)
	}
}
