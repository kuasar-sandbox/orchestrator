package nodectl

import (
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

func admitInstance(t *testing.T, s *State, a resource.ClientAccount) Reservation {
	t.Helper()
	r, _, err := s.Admit(AdmitSpec{ClientID: a.ClientID, Process: a.Process, SandboxID: a.SandboxID, Token: a.ClientID + "-token", PeerPID: a.Process.PID,
		Capacity: Resources{MemoryBytes: 2 << 30, CPUMilli: 1000}, ConfiguredAllocatable: Resources{MemoryBytes: 128 << 20, CPUMilli: 1000},
		InitialBudget: a.Memory, LeasePath: a.LeasePath, CgroupPath: a.CgroupPath, CleanupScope: a.CleanupScope, ClientFeatures: []string{resource.FeatureClientInstances}})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestClientStateIndependentGenerations(t *testing.T) {
	s := makeState(8<<30, 0)
	if err := s.SetAccountDirectory(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	r0 := admitInstance(t, s, accountFixture(t, "same", resource.RoleRuntime, "default", 512<<20))
	h0 := accountFixture(t, "same", resource.RoleHolder, "default", 0)
	h0.Phase, h0.SourceClientID = resource.PhasePending, r0.ClientID
	if _, err := s.RegisterHolder(h0, "holder-token", nil); err != nil {
		t.Fatal(err)
	}
	before := s.ResourceSnapshot()
	h, err := s.SplitMemory(r0.Token, h0.ClientID, r0.Revision)
	if err != nil {
		t.Fatal(err)
	}
	if h.ReservationMemory != r0.ReservationMemory || s.ResourceSnapshot().Reserved.MemoryBytes != before.Reserved.MemoryBytes {
		t.Fatal("Split changed pool memory")
	}
	if s.ResourceSnapshot().Reserved.CPUMilli != 0 {
		t.Fatal("retiring runtime still consumes CPU")
	}
	r1 := admitInstance(t, s, accountFixture(t, "same", resource.RoleRuntime, "default", 512<<20))
	if s.ResourceSnapshot().Reserved.MemoryBytes != 1<<30 {
		t.Fatal("same SID new instance replaced holder charge")
	}
	if got, ok := s.SnapshotSandboxResource("same"); !ok || got.ReservationMemory != r1.ReservationMemory {
		t.Fatal("business selector did not choose active runtime")
	}
	if _, _, err := s.Sync(SyncSpec{ClientID: r0.ClientID, SandboxID: r0.SandboxID, Token: "late", Capacity: r0.Capacity, ReservationMemory: r0.ReservationMemory}); err == nil {
		t.Fatal("retired StateSync restored transferred Q")
	}
	if _, _, err := s.ReconcileAndGrant(r0.Token, r0.ReservationMemory, 1, "normal", nil); err == nil {
		t.Fatal("retired client changed budget")
	}
	if _, err = s.EndClient(h.ClientID); err != nil {
		t.Fatal(err)
	}
	if s.ResourceSnapshot().Reserved.MemoryBytes != 1<<30 {
		t.Fatal("holder ended before producer cleanup")
	}
	// R1 has a newer dynamic budget than any durable account snapshot.
	s.mu.Lock()
	err = s.replaceReservationMemoryLocked(s.byCID[r1.ClientID], 256<<20)
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.EndClient(r0.ClientID); err != nil {
		t.Fatal(err)
	}
	if s.ResourceSnapshot().Reserved.MemoryBytes != 256<<20 {
		t.Fatal("cleanup restored an old R1 balance or leaked H0")
	}
	if _, ok := s.ClientSnapshot(r1.ClientID); !ok {
		t.Fatal("old cleanup removed new instance")
	}
	if _, ok := s.ClientSnapshot(h.ClientID); ok {
		t.Fatal("settled holder remains in active ledger")
	}
}

func TestClientStateStaleRevisionCannotSplit(t *testing.T) {
	s := makeState(8<<30, 0)
	s.SetAccountDirectory(t.TempDir())
	r := admitInstance(t, s, accountFixture(t, "same", resource.RoleRuntime, "default", 512<<20))
	h := accountFixture(t, "same", resource.RoleHolder, "default", 0)
	h.Phase, h.SourceClientID = resource.PhasePending, r.ClientID
	if _, err := s.RegisterHolder(h, "holder-token", nil); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	err := s.replaceReservationMemoryLocked(s.byCID[r.ClientID], 256<<20)
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.SplitMemory(r.Token, h.ClientID, r.Revision); err == nil {
		t.Fatal("stale revision transferred a different budget")
	}
	current, _ := s.ClientSnapshot(r.ClientID)
	if _, err = s.SplitMemory(r.Token, h.ClientID, current.Revision); err != nil {
		t.Fatal(err)
	}
}
