package nodectl

import (
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

func reviewAccountPair(t *testing.T) (*State, Reservation, resource.ClientAccount) {
	t.Helper()
	s := makeState(8<<30, 0)
	if err := s.SetAccountDirectory(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	r := admitInstance(t, s, accountFixture(t, "review", resource.RoleRuntime, "default", 512<<20))
	h := accountFixture(t, r.SandboxID, resource.RoleHolder, "default", 0)
	h.Phase, h.SourceClientID = resource.PhasePending, r.ClientID
	if _, err := s.RegisterHolder(h, "holder-token", nil); err != nil {
		t.Fatal(err)
	}
	return s, r, h
}

func TestSplitReplayRepairsRenameBeforeDirectorySync(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("requires directory read denial")
	}
	s, r, h := reviewAccountPair(t)
	store := clientAccountStore{s.accountDirectory}
	// This is the actual transaction writer's post-rename failure boundary:
	// file creation and rename work, opening the parent for fsync does not.
	_, err := store.update(r.SandboxID, func(a *clientAccounts) error {
		if _, err := a.split(r.ClientID, h.ClientID, r.Revision); err != nil {
			return err
		}
		return os.Chmod(store.directory, 0300)
	})
	defer os.Chmod(store.directory, 0700)
	if !errors.Is(err, os.ErrPermission) {
		t.Fatalf("expected post-rename failure: %v", err)
	}
	if err = os.Chmod(store.directory, 0700); err != nil {
		t.Fatal(err)
	}
	disk, err := store.read(r.SandboxID)
	if err != nil || disk.Clients[h.ClientID].Phase != resource.PhaseActive {
		t.Fatalf("rename did not commit: %v", err)
	}
	for n := 0; n < 3; n++ {
		a, found, err := s.SplitReplay(r.ClientID, h.ClientID, r.Revision)
		if err != nil || !found || a.Phase != resource.PhaseActive {
			t.Fatalf("replay: %+v %v %v", a, found, err)
		}
		source, _ := s.ClientSnapshot(r.ClientID)
		target, _ := s.ClientSnapshot(h.ClientID)
		if source.Phase != resource.PhaseRetiring || source.ReservationMemory != 0 || target.Phase != resource.PhaseActive || target.ReservationMemory != r.ReservationMemory {
			t.Fatalf("disk/memory disagreement: R=%+v H=%+v", source, target)
		}
		if s.runtimeBySID[r.SandboxID] != "" || s.ResourceSnapshot().Reserved.MemoryBytes != r.ReservationMemory {
			t.Fatal("replay failed to reconcile index/pool, or transferred twice")
		}
	}
	if _, err := s.EndClient(h.ClientID); err != nil {
		t.Fatal(err)
	}
	a, found, err := s.SplitReplay(r.ClientID, h.ClientID, r.Revision)
	if err != nil || !found || a.Phase != resource.PhaseEnded {
		t.Fatalf("ended replay: %+v %v", a, err)
	}
	current, _ := s.ClientSnapshot(h.ClientID)
	if current.Phase != resource.PhaseEnded {
		t.Fatal("replay revived ended holder")
	}
}

func TestSplitReplayReadFailureIsExplicitlyRetryable(t *testing.T) {
	s, r, h := reviewAccountPair(t)
	if _, err := s.SplitMemory(r.Token, h.ClientID, r.Revision); err != nil {
		t.Fatal(err)
	}
	store := clientAccountStore{s.accountDirectory}
	path := store.path(r.SandboxID)
	saved := path + ".saved"
	if err := os.Rename(path, saved); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	server := &Server{State: s}
	reply := server.handleSplitInstance(&Message{ClientID: r.ClientID, TargetClientID: h.ClientID, Revision: r.Revision}, r.Token, r.Process.PID)
	if reply.Type != TypeError || reply.Reason != "resource_retry" {
		t.Fatalf("ambiguous result misclassified: %+v", reply)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(saved, path); err != nil {
		t.Fatal(err)
	}
	reply = server.handleSplitInstance(&Message{ClientID: r.ClientID, TargetClientID: h.ClientID, Revision: r.Revision}, r.Token, r.Process.PID)
	if reply.Type != TypeAck || reply.Account.Memory != r.ReservationMemory {
		t.Fatalf("replay failed: %+v", reply)
	}
}

func TestFirstSplitRejectsUnconfirmedRecoveryBalance(t *testing.T) {
	for _, revision := range []uint64{1, 7} {
		t.Run(string(rune('0'+revision)), func(t *testing.T) {
			s := makeState(8<<30, 0)
			s.SetAccountDirectory(t.TempDir())
			a := accountFixture(t, "recovered", resource.RoleRuntime, "default", 512<<20)
			if err := s.InstallProvisional(ProvisionalSpec{ClientID: a.ClientID, Process: a.Process, SandboxID: a.SandboxID,
				PeerPID: a.Process.PID, Capacity: Resources{MemoryBytes: 1 << 30, CPUMilli: 1000},
				ReservationMemory: 1 << 30, InitialBudget: 1 << 30, RecoverySource: RecoveryLease, RecoveryKey: "client:" + a.ClientID, LeasePath: a.LeasePath,
				ClientFeatures: []string{resource.FeatureClientInstances}}); err != nil {
				t.Fatal(err)
			}
			// Same-CID registration restores its session but cannot confirm Q.
			s.mu.Lock()
			r := s.byCID[a.ClientID]
			r.Token = "restored-session"
			s.tokenToCID[r.Token] = a.ClientID
			s.mu.Unlock()
			h := accountFixture(t, a.SandboxID, resource.RoleHolder, "default", 0)
			h.Phase, h.SourceClientID = resource.PhasePending, a.ClientID
			if _, err := s.RegisterHolder(h, "holder", nil); err != nil {
				t.Fatal(err)
			}
			if _, err := s.SplitMemory("restored-session", h.ClientID, revision); !errors.Is(err, errSplitNotCommitted) {
				t.Fatalf("unconfirmed Q transferred: %v", err)
			}
			source, _ := s.ClientSnapshot(a.ClientID)
			target, _ := s.ClientSnapshot(h.ClientID)
			if source.ReservationMemory != 1<<30 || target.ReservationMemory != 0 || target.Phase != resource.PhasePending {
				t.Fatal("rejection lost conservative cover")
			}
		})
	}
}

func TestSplitRecoveryRetainsRuntimeCacheAndOriginalPool(t *testing.T) {
	s, r, h := reviewAccountPair(t)
	s.mu.Lock()
	current := s.byCID[r.ClientID]
	if err := s.removeAggregatesLocked(current); err != nil {
		t.Fatal(err)
	}
	current.CacheReservation, current.CacheMax = 16<<20, 16<<20
	if err := s.addAggregatesLocked(current); err != nil {
		t.Fatal(err)
	}
	s.mu.Unlock()
	if _, err := s.SplitMemory(r.Token, h.ClientID, r.Revision); err != nil {
		t.Fatal(err)
	}
	recovered := makeState(8<<30, 0)
	recovered.SetAccountDirectory(s.accountDirectory)
	if err := (&Inventory{}).recoverClientAccounts(recovered, map[int]bool{}); err != nil {
		t.Fatal(err)
	}
	got, ok := recovered.ClientSnapshot(r.ClientID)
	if !ok || got.Phase != resource.PhaseRetiring || got.CacheReservation != 16<<20 || recovered.ResourceSnapshot().CacheAllocated != 16<<20 {
		t.Fatalf("cache responsibility lost: %+v %+v", got, recovered.ResourceSnapshot())
	}
	if _, err := recovered.EndClient(r.ClientID); err != nil {
		t.Fatal(err)
	}
	replacement := makeState(8<<30, 0)
	replacement.PoolName = "replacement"
	replacement.SetAccountDirectory(s.accountDirectory)
	err := (&Inventory{}).recoverClientAccounts(replacement, map[int]bool{})
	if err == nil || !strings.Contains(err.Error(), h.ClientID) || !strings.Contains(err.Error(), "default") {
		t.Fatalf("silently moved outstanding H to replacement pool: %v", err)
	}
}
