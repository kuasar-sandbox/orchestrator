package nodectl

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

func accountFixture(t *testing.T, sid, role, pool string, memory uint64) resource.ClientAccount {
	t.Helper()
	id, err := resource.NewClientID()
	if err != nil {
		t.Fatal(err)
	}
	p, err := resource.IdentifyProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	return resource.ClientAccount{ClientID: id, SandboxID: sid, Role: role, Phase: resource.PhaseActive, Pool: pool, Memory: memory, Revision: 1, Process: p, LeasePath: filepath.Join(t.TempDir(), id)}
}

func installAccountPair(t *testing.T, s clientAccountStore) (resource.ClientAccount, resource.ClientAccount) {
	t.Helper()
	r := accountFixture(t, "demo", resource.RoleRuntime, "first", 512<<20)
	h := accountFixture(t, "demo", resource.RoleHolder, "first", 0)
	h.Phase, h.SourceClientID = resource.PhasePending, r.ClientID
	_, err := s.update("demo", func(a *clientAccounts) error {
		if err := a.register(r); err != nil {
			return err
		}
		return a.register(h)
	})
	if err != nil {
		t.Fatal(err)
	}
	return r, h
}

func TestClientAccountsSplitRestartAndBothExitOrders(t *testing.T) {
	for _, holderFirst := range []bool{true, false} {
		t.Run(map[bool]string{true: "holder-first", false: "runtime-first"}[holderFirst], func(t *testing.T) {
			s := clientAccountStore{t.TempDir()}
			r, h := installAccountPair(t, s)
			next := accountFixture(t, "demo", resource.RoleRuntime, "second", 512<<20)
			_, err := s.update("demo", func(a *clientAccounts) error { _, err := a.split(r.ClientID, h.ClientID, r.Revision); return err })
			if err != nil {
				t.Fatal(err)
			}
			// A new store models a coordinator restart with no process-local state.
			s = clientAccountStore{s.directory}
			a, err := s.update("demo", func(a *clientAccounts) error { return a.register(next) })
			if err != nil {
				t.Fatal(err)
			}
			if a.Clients[r.ClientID].Memory != 0 || a.Clients[h.ClientID].Memory != r.Memory || a.Clients[next.ClientID].Pool != "second" {
				t.Fatalf("bad split: %+v", a.Clients)
			}
			first, second := r.ClientID, h.ClientID
			if holderFirst {
				first, second = second, first
			}
			a, err = s.update("demo", func(a *clientAccounts) error { _, err := a.end(first); return err })
			if err != nil {
				t.Fatal(err)
			}
			if a.Clients[h.ClientID].Memory != r.Memory {
				t.Fatal("Q released before both owners finished")
			}
			a, err = s.update("demo", func(a *clientAccounts) error { _, err := a.end(second); return err })
			if err != nil {
				t.Fatal(err)
			}
			if a.Clients[h.ClientID].Memory != 0 || a.Clients[h.ClientID].Phase != resource.PhaseReleased || a.Clients[next.ClientID].Memory != next.Memory {
				t.Fatalf("bad settlement: %+v", a.Clients)
			}
			// Lost Split/Release ACKs never debit R or R1 again.
			a, err = s.update("demo", func(a *clientAccounts) error {
				if _, err := a.split(r.ClientID, h.ClientID, r.Revision); err != nil {
					return err
				}
				_, err := a.end(first)
				return err
			})
			if err != nil || a.Clients[next.ClientID].Memory != next.Memory {
				t.Fatalf("replay: %v %+v", err, a)
			}
		})
	}
}

func TestClientAccountsRejectStaleSplitAndUnknownRelease(t *testing.T) {
	s := clientAccountStore{t.TempDir()}
	r, h := installAccountPair(t, s)
	for _, rev := range []uint64{0, r.Revision + 1} {
		if _, err := s.update("demo", func(a *clientAccounts) error { _, err := a.split(r.ClientID, h.ClientID, rev); return err }); err == nil {
			t.Fatal("accepted stale revision")
		}
	}
	if _, err := s.update("demo", func(a *clientAccounts) error { _, err := a.end("missing"); return err }); err == nil {
		t.Fatal("unknown Release acknowledged")
	}
	if _, err := s.update("demo", func(a *clientAccounts) error { _, err := a.end(r.ClientID); return err }); err == nil {
		t.Fatal("pending inherited FD lost its coverage")
	}
	a, err := s.read("demo")
	if err != nil {
		t.Fatal(err)
	}
	if a.Clients[r.ClientID].Memory != r.Memory || a.Clients[h.ClientID].Phase != resource.PhasePending {
		t.Fatal("failed operation changed accounts")
	}
	_, err = s.update("demo", func(a *clientAccounts) error {
		if _, err := a.end(h.ClientID); err != nil {
			return err
		}
		_, err := a.end(r.ClientID)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestClientAccountsConcurrentPoolsAndFailedCommit(t *testing.T) {
	s := clientAccountStore{t.TempDir()}
	var wg sync.WaitGroup
	errs := make(chan error, 24)
	for i := 0; i < 24; i++ {
		c := accountFixture(t, "same-sid", resource.RoleRuntime, []string{"a", "b"}[i%2], uint64(i+1))
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.update(c.SandboxID, func(a *clientAccounts) error { return a.register(c) })
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	a, err := s.read("same-sid")
	if err != nil {
		t.Fatal(err)
	}
	if len(a.Clients) != 24 {
		t.Fatalf("lost updates across pools: %d", len(a.Clients))
	}
	var sum uint64
	for _, c := range a.Clients {
		sum += c.Memory
	}
	if sum != 300 {
		t.Fatalf("balance=%d", sum)
	}
	want := errors.New("failed before commit")
	_, err = s.update("same-sid", func(a *clientAccounts) error { clear(a.Clients); return want })
	if !errors.Is(err, want) {
		t.Fatal(err)
	}
	a, err = s.read("same-sid")
	if err != nil || len(a.Clients) != 24 {
		t.Fatalf("failed transaction was visible: %v", err)
	}
	entries, err := s.list()
	if err != nil || len(entries) != 24 {
		t.Fatalf("restart inventory: %v (%d)", err, len(entries))
	}
}

func TestClientAccountsMissingSourceFailsClosed(t *testing.T) {
	s := clientAccountStore{t.TempDir()}
	r, h := installAccountPair(t, s)
	a, err := s.update("demo", func(a *clientAccounts) error { _, err := a.split(r.ClientID, h.ClientID, r.Revision); return err })
	if err != nil {
		t.Fatal(err)
	}
	delete(a.Clients, r.ClientID)
	if err := a.validate(); err == nil {
		t.Fatal("missing source was treated as released")
	}
	if _, err = s.update("demo", func(a *clientAccounts) error { delete(a.Clients, r.ClientID); return nil }); err == nil {
		t.Fatal("committed a missing source dependency")
	}
}
