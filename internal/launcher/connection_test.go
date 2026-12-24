package launcher

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coreos/go-systemd/v22/dbus"
)

type testBus struct {
	systemdConn
	down    atomic.Bool
	starts  atomic.Int32
	onList  func() error
	onStart func(chan<- string) error
}

func (b *testBus) Connected() bool { return !b.down.Load() }
func (b *testBus) Close()          { b.down.Store(true) }
func (b *testBus) ListUnitsByPatternsContext(context.Context, []string, []string) ([]dbus.UnitStatus, error) {
	if b.onList != nil {
		return nil, b.onList()
	}
	return []dbus.UnitStatus{{Name: "test.service"}}, nil
}
func (b *testBus) StartUnitContext(_ context.Context, _, _ string, ch chan<- string) (int, error) {
	b.starts.Add(1)
	if b.onStart != nil {
		return 1, b.onStart(ch)
	}
	ch <- "done"
	return 1, nil
}
func testManager(t *testing.T, dial func(context.Context) (systemdConn, error)) *Systemd {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	s := &Systemd{ctx: ctx, cancel: cancel, dial: dial}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestSharedReconnectAndWaiterCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		release := make(chan struct{})
		var lifetime context.Context
		s := testManager(t, func(ctx context.Context) (systemdConn, error) {
			calls.Add(1)
			lifetime = ctx
			<-release
			return &testBus{}, nil
		})
		ctx, cancel := context.WithCancel(t.Context())
		failed := make(chan error, 1)
		go func() { failed <- s.EnsureConnected(ctx) }()
		synctest.Wait()
		var wg sync.WaitGroup
		for range 32 {
			wg.Go(func() {
				if _, err := s.List(t.Context(), "*"); err != nil {
					t.Error(err)
				}
			})
		}
		synctest.Wait()
		cancel()
		if !errors.Is(<-failed, context.Canceled) {
			t.Fatal("waiter did not cancel")
		}
		close(release)
		wg.Wait()
		time.Sleep(2 * reconnectTimeout)
		if calls.Load() != 1 || lifetime.Err() != nil {
			t.Fatalf("dials=%d, lifetime=%v", calls.Load(), lifetime.Err())
		}
		_ = s.Close()
		if lifetime.Err() == nil || s.ConnectionReady() || s.EnsureConnected(t.Context()) == nil || calls.Load() != 1 {
			t.Fatal("closed manager reopened")
		}
	})
}

func TestDialFailureIsSharedAndRecoveryIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		s := testManager(t, func(ctx context.Context) (systemdConn, error) {
			if calls.Add(1) == 1 {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return &testBus{}, nil
		})
		if err := s.EnsureConnected(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("unbounded or wrong failure: %v", err)
		}
		synctest.Wait()
		for range 100 {
			if s.ConnectionReady() || s.EnsureConnected(t.Context()) == nil {
				t.Fatal("outage ignored")
			}
		}
		if calls.Load() != 1 {
			t.Fatal("dial storm")
		}
		time.Sleep(time.Second)
		if err := s.Start(t.Context(), "test.service"); err != nil || calls.Load() != 2 {
			t.Fatalf("recovery: %v", err)
		}
	})
}

func TestCloseDuringReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		late := &testBus{}
		s := testManager(t, func(ctx context.Context) (systemdConn, error) { <-ctx.Done(); return late, nil })
		result := make(chan error, 1)
		go func() { result <- s.EnsureConnected(t.Context()) }()
		synctest.Wait()
		_ = s.Close()
		synctest.Wait()
		if <-result == nil || late.Connected() || s.ConnectionReady() {
			t.Fatal("late connection escaped Close")
		}
	})
}

func TestReadRetryAndAmbiguousStart(t *testing.T) {
	failed := errors.New("operation failed")
	for _, tc := range []struct {
		name       string
		drop, wait bool
	}{
		{"ordinary failure", false, false}, {"reply lost", true, false}, {"job signal lost", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first, second := &testBus{}, &testBus{}
			first.onStart = func(chan<- string) error {
				if tc.drop {
					first.Close()
				}
				if tc.wait {
					return nil
				}
				return failed
			}
			var calls atomic.Int32
			s := testManager(t, func(context.Context) (systemdConn, error) { calls.Add(1); return second, nil })
			s.conn = first
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if err := s.Start(ctx, "test.service"); err == nil || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("lost job: %v", err)
			}
			if first.starts.Load() != 1 || second.starts.Load() != 0 || calls.Load() != 0 {
				t.Fatal("replayed a submitted start")
			}
			if tc.drop {
				if err := s.Start(ctx, "next.service"); err != nil || second.starts.Load() != 1 {
					t.Fatalf("next start: %v", err)
				}
			} else {
				first.onList = func() error { return failed }
				if _, err := s.List(ctx, "*"); !errors.Is(err, failed) || calls.Load() != 0 {
					t.Fatal("ordinary error triggered reconnect")
				}
				first.onList = func() error { first.Close(); return failed }
				if units, err := s.List(ctx, "*"); err != nil || len(units) != 1 || calls.Load() != 1 {
					t.Fatalf("read retry: %v", err)
				}
			}
		})
	}
}

func TestSystemdReconnectAfterPrivateConnectionLoss(t *testing.T) {
	if os.Getenv("REQUIRE_LAUNCHER_SYSTEMD") != "1" {
		t.Skip("requires explicit privileged systemd fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	s, err := NewSystemd(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for range 2 {
		conn, err := s.acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		conn.Close()
		var wg sync.WaitGroup
		for range 12 {
			wg.Go(func() {
				if _, err := s.List(ctx, "kuasar-reconnect-*.service"); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		if current, err := s.acquire(ctx); err != nil || current == conn {
			t.Fatalf("connection not replaced: %v", err)
		}
	}
}
