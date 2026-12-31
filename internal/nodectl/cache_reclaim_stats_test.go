package nodectl

import (
	"fmt"
	"testing"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

func reclaimView(t *testing.T, srv *Server) *resource.CacheReclaimView {
	t.Helper()
	page := srv.handleAdminList(&Message{ListLimit: 1})
	if page.Type != TypeAck || len(page.Reservations) != 1 || page.Reservations[0].CacheReclaim == nil {
		t.Fatalf("missing reclaim view: %+v", page)
	}
	return page.Reservations[0].CacheReclaim
}

func TestCacheCoordinatorReclaimStats(t *testing.T) {
	srv := &Server{State: makeState(1<<30, 0)}
	c := srv.cacheCoordinator()
	r := admitReclaimTest(t, c, "", "owner", 32<<20)
	initial := reclaimView(t, srv)
	if initial.StatsID == "" || initial.CompletedTasks != 0 {
		t.Fatalf("initial sample: %+v", initial)
	}
	legacy := srv.handleAdminList(&Message{})
	if len(legacy.Reservations) != 1 || legacy.Reservations[0].CacheReclaim != nil {
		t.Fatal("legacy list gained details")
	}
	now := time.Now()
	c.clock = func() time.Time { return now }
	var seq, missing, reported, returned uint64
	for _, tc := range []struct {
		name  string
		bytes uint64
		pages *uint64
		valid bool
	}{
		{"empty", 4 << 20, new(uint64(0)), true},
		{"partial", 256 << 10, new(uint64(128)), true},
		{"rollback", 0, new(uint64(64)), true},
		{"missing", 4 << 20, nil, false},
		{"excess", 4 << 20, new(uint64(1025)), false},
		{"full", 4 << 20, new(uint64(1024)), true},
	} {
		now = now.Add(time.Second)
		task := updateReclaimTest(t, c, r, resource.CacheReclaimState{LastSeq: seq, Intent: reclaimIntent(seq+1, seq+1, 4<<20)}).Task
		if task == nil {
			t.Fatalf("%s: no task", tc.name)
		}
		seq = task.Seq
		current := task.Target + task.MaxBytes - tc.bytes
		in := resource.CacheReclaimState{RunID: r.run, LastSeq: seq, Current: current, Done: &resource.CacheReclaimDone{Task: *task, Current: current, EvictedCleanPages: tc.pages}}
		bad := in
		bad.Current += 4096
		if _, err := c.Update(r.token, &bad); err == nil || reclaimView(t, srv).CompletedTasks != seq-1 {
			t.Fatal("failed settlement published a result")
		}
		if out, err := c.Update(r.token, &in); err != nil || out.Ack != seq || out.Reservation != current {
			t.Fatalf("%s: settlement %+v %v", tc.name, out, err)
		}
		returned += tc.bytes
		if tc.valid {
			reported += *tc.pages
		} else {
			missing++
		}
		stats := reclaimView(t, srv)
		if stats.StatsID != initial.StatsID || stats.CompletedTasks != seq || stats.YieldTasks != 0 ||
			stats.UnreportedTasks != missing || stats.TotalReturnedBytes != returned || stats.ReportedEvictedCleanPages != reported {
			t.Fatalf("%s: unexpected stats %+v", tc.name, stats)
		}
	}
	if initial.CompletedTasks != 0 {
		t.Fatal("initial snapshot changed")
	}
}

func TestCacheCoordinatorReclaimStatsReplay(t *testing.T) {
	srv := &Server{State: makeState(1<<30, 0)}
	c := srv.cacheCoordinator()
	r := admitReclaimTest(t, c, "", "owner", 32<<20)
	task := updateReclaimTest(t, c, r, resource.CacheReclaimState{Intent: reclaimIntent(1, 1, 4<<20)}).Task
	in := resource.CacheReclaimState{RunID: r.run, Current: 28 << 20, LastSeq: task.Seq, Done: &resource.CacheReclaimDone{Task: *task, Current: 28 << 20, EvictedCleanPages: new(uint64(512))}}
	updateReclaimTest(t, c, r, in)
	before := reclaimView(t, srv)
	// Lost ACK. A live StateSync must preserve the old result and epoch.
	if _, _, _, err := c.Sync(syncReclaimSpec(r, in.Current, "again"), &in); err != nil {
		t.Fatal(err)
	}
	if g, _, err := c.Grant("again", 28<<20, 4<<20, r.spec.CacheMax, 0, nil); err != nil || g.Reservation != 32<<20 {
		t.Fatalf("growth: %+v %v", g, err)
	}
	if out, err := c.Update("again", &in); err != nil || out.Reservation != 32<<20 {
		t.Fatalf("stale completion: %+v %v", out, err)
	}
	if got := reclaimView(t, srv); got.StatsID != before.StatsID || got.CompletedTasks != 1 || got.TotalReturnedBytes != 4<<20 || got.ReportedEvictedCleanPages != 512 {
		t.Fatalf("duplicate changed history: %+v", got)
	}

	// If the ACK is lost across restart instead, the historical task, not
	// the provisional maximum, defines the first return of a new epoch.
	restart := &Server{State: makeState(1<<30, 0)}
	if err := restart.State.InstallProvisional(ProvisionalSpec{SandboxID: r.spec.SandboxID, PeerPID: r.spec.PeerPID, CgroupPath: r.spec.CgroupPath, Capacity: r.spec.Capacity,
		ConfiguredAllocatable: r.spec.ConfiguredAllocatable, ReservationMemory: r.spec.Capacity.MemoryBytes, CacheReservation: r.spec.CacheMax, CacheMax: r.spec.CacheMax, InitialBudget: r.spec.Capacity.MemoryBytes,
		RecoverySource: RecoveryLease, RecoveryKey: "lease:" + r.spec.SandboxID, ClientFeatures: r.spec.ClientFeatures}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := restart.cacheCoordinator().Sync(syncReclaimSpec(r, in.Current, "new"), &in); err != nil {
		t.Fatal(err)
	}
	*in.Done.EvictedCleanPages = 0
	got := reclaimView(t, restart)
	if got.StatsID == "" || got.StatsID == before.StatsID || got.CompletedTasks != 1 || got.TotalReturnedBytes != 4<<20 ||
		got.ReportedEvictedCleanPages != 512 {
		t.Fatalf("recovered statistics: %+v", got)
	}
}

func TestAdminListCacheReclaimStatsPerInstance(t *testing.T) {
	srv, client, cleanup := startTestServer(t, 1<<50)
	defer cleanup()
	c := srv.cacheCoordinator()
	now := time.Now()
	c.clock = func() time.Time { now = now.Add(time.Second); return now }
	// Reverse SID order relative to the client cursor to catch misaligned joins.
	const count = 100
	sid := func(i int) string { return fmt.Sprintf("sandbox-%032x", i) }
	for i := 1; i <= count; i++ {
		r := admitReclaimTest(t, c, "", sid(count+1-i), 32<<20, fmt.Sprintf("%032x", i))
		task := updateReclaimTest(t, c, r, resource.CacheReclaimState{Intent: reclaimIntent(1, 1, 4<<20)}).Task
		if task == nil {
			t.Fatal("missing task")
		}
		updateReclaimTest(t, c, r, resource.CacheReclaimState{LastSeq: task.Seq, Done: &resource.CacheReclaimDone{Task: *task, Current: task.Target, EvictedCleanPages: new(uint64(i))}})
	}
	installReservationForTest(t, srv.State, Reservation{ClientID: fmt.Sprintf("%032x", count+1), SandboxID: sid(1), Role: resource.RoleHolder, Phase: resource.PhaseActive, RecoverySource: RecoveryAdmit, Stage: StageSettled})
	first := srv.handleAdminList(&Message{ListLimit: DefaultAdminListPageSize})
	if first.Type != TypeAck || first.ListNext == "" {
		t.Fatalf("expected a frame-limited page, got %d rows, type=%s", len(first.Reservations), first.Type)
	}
	t.Logf("first page: %d/%d rows", len(first.Reservations), count+1)
	all, err := client.AdminList()
	if err != nil || len(all) != count+1 {
		t.Fatalf("received %d rows: %v", len(all), err)
	}
	for i, row := range all[:count] {
		if row.CacheReclaim == nil || row.ClientID != fmt.Sprintf("%032x", i+1) || row.SandboxID != sid(count-i) ||
			row.CacheReclaim.StatsID == "" || row.CacheReclaim.ReportedEvictedCleanPages != uint64(i+1) {
			t.Fatalf("row %d: %+v", i, row)
		}
	}
	if all[count].Role != resource.RoleHolder || all[count].CacheReclaim != nil {
		t.Fatal("holder inherited runtime statistics")
	}
}

func TestCacheCoordinatorReclaimStatsYield(t *testing.T) {
	c, _, _, donor, borrower := twoPoolReclaimTest(t, false)
	cacheDemandTest(t, c, borrower, 16<<20, 4096)
	task := c.Poll(donor.token).Task
	if task == nil || task.MaxBytes != 4096 || task.Source != resource.CacheReclaimYield {
		t.Fatalf("unexpected task: %+v", task)
	}
	// This would fit a full batch but exceeds the actual one-page authority.
	updateReclaimTest(t, c, donor, resource.CacheReclaimState{LastSeq: task.Seq, Done: &resource.CacheReclaimDone{Task: *task, Current: task.Target, EvictedCleanPages: new(uint64(2))}})
	stats := c.members[donor.spec.SandboxID].stats
	if stats.CompletedTasks != 1 || stats.YieldTasks != 1 || stats.UnreportedTasks != 1 || stats.TotalReturnedBytes != 4096 ||
		stats.ReportedEvictedCleanPages != 0 {
		t.Fatalf("incorrect yield stats: %+v", stats)
	}
}
