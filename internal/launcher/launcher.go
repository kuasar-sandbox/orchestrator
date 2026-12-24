// Package launcher abstracts how sandbox/build runner units are supervised. The
// primary implementation drives systemd template units keyed by run-id over
// D-Bus; a fork-exec fallback can implement the same interface for non-systemd hosts.
package launcher

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/coreos/go-systemd/v22/dbus"
)

// Unit is a minimal view of a systemd unit's liveness.
type Unit struct {
	Name        string
	ActiveState string // active | activating | failed | inactive | ...
	SubState    string
}

// Launcher supervises sandbox-ctl instances.
type Launcher interface {
	// Start launches the template instance ("replace" job mode) and waits
	// for the start job to settle.
	Start(ctx context.Context, unit string) error
	// Stop stops the unit (SIGTERM then SIGKILL after TimeoutStopSec via the unit).
	Stop(ctx context.Context, unit string) error
	// ResetFailed clears a failed unit so its name is reusable.
	ResetFailed(ctx context.Context, unit string) error
	// List returns units matching the glob pattern (the liveness authority).
	List(ctx context.Context, pattern string) ([]Unit, error)
	// Reload re-reads unit files after node-ctl installs/updates them.
	Reload(ctx context.Context) error
	Close() error
}

// Systemd is the systemd-D-Bus Launcher.
type Systemd struct {
	mu         sync.Mutex
	conn       systemdConn
	ctx        context.Context
	cancel     context.CancelFunc
	connCancel context.CancelFunc
	dial       func(context.Context) (systemdConn, error)
	dialing    chan struct{}
	retryAt    time.Time
	lastErr    error

	stopMu   sync.Mutex
	stopping map[string]chan struct{}
}

// NewSystemd connects to the system bus' systemd manager.
func NewSystemd(ctx context.Context) (*Systemd, error) {
	lifetime, cancel := context.WithCancel(ctx)
	s := &Systemd{ctx: lifetime, cancel: cancel, dial: func(ctx context.Context) (systemdConn, error) {
		conn, err := dbus.NewSystemdConnectionContext(ctx)
		if err != nil {
			return nil, err
		}
		return conn, nil
	}}
	if err := s.EnsureConnected(ctx); err != nil {
		cancel()
		return nil, fmt.Errorf("launcher: connect systemd: %w", err)
	}
	return s, nil
}

func (s *Systemd) Close() error {
	s.cancel()
	s.mu.Lock()
	conn := s.conn
	s.conn = nil
	s.mu.Unlock()
	if conn != nil {
		conn.Close()
	}
	return nil
}

func (s *Systemd) Start(ctx context.Context, unit string) error {
	conn, err := s.acquire(ctx)
	if err != nil {
		return err
	}
	ch := make(chan string, 1)
	if _, err := conn.StartUnitContext(ctx, unit, "replace", ch); err != nil {
		return fmt.Errorf("launcher: start %s: %w", unit, err)
	}
	return waitJob(ctx, conn, unit, "start", ch)
}

func (s *Systemd) Stop(ctx context.Context, unit string) error {
	unlock, err := s.lockStop(ctx, unit)
	if err != nil {
		return err
	}
	defer unlock()
	conn, err := s.acquire(ctx)
	if err != nil {
		return err
	}
	ch := make(chan string, 1)
	if _, err := conn.StopUnitContext(ctx, unit, "replace", ch); err != nil {
		return fmt.Errorf("launcher: stop %s: %w", unit, err)
	}
	return waitJob(ctx, conn, unit, "stop", ch)
}

// systemd can coalesce concurrent StopUnit calls into the same job. go-systemd
// keeps one completion channel per job, so a later call would replace the first
// caller's channel. Serialize only stops for that unit, through job completion;
// other units and canceled waiters remain independent. Entries live only while
// a stop owns them, and a canceled owner lets the next caller retry the job.
func (s *Systemd) lockStop(ctx context.Context, unit string) (func(), error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.stopMu.Lock()
		done := s.stopping[unit]
		if done == nil {
			if s.stopping == nil {
				s.stopping = make(map[string]chan struct{})
			}
			done = make(chan struct{})
			s.stopping[unit] = done
			s.stopMu.Unlock()
			return func() {
				s.stopMu.Lock()
				delete(s.stopping, unit)
				close(done)
				s.stopMu.Unlock()
			}, nil
		}
		s.stopMu.Unlock()
		select {
		case <-done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (s *Systemd) ResetFailed(ctx context.Context, unit string) error {
	// Best-effort: a non-failed unit returns an error we ignore.
	if conn, err := s.acquire(ctx); err == nil {
		_ = conn.ResetFailedUnitContext(ctx, unit)
	}
	return nil
}

func (s *Systemd) Reload(ctx context.Context) error {
	conn, err := s.acquire(ctx)
	if err != nil {
		return err
	}
	if err := conn.ReloadContext(ctx); err != nil {
		return fmt.Errorf("launcher: daemon-reload: %w", err)
	}
	return nil
}

func (s *Systemd) List(ctx context.Context, pattern string) ([]Unit, error) {
	states := []string{"active", "activating", "reloading", "failed", "deactivating"}
	var us []dbus.UnitStatus
	err := s.read(ctx, func(conn systemdConn) error {
		var err error
		us, err = conn.ListUnitsByPatternsContext(ctx, states, []string{pattern})
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("launcher: list %s: %w", pattern, err)
	}
	out := make([]Unit, 0, len(us))
	for _, u := range us {
		out = append(out, Unit{Name: u.Name, ActiveState: u.ActiveState, SubState: u.SubState})
	}
	return out, nil
}

func waitJob(ctx context.Context, conn systemdConn, unit, op string, ch <-chan string) error {
	// A dropped signal socket cannot deliver JobRemoved.
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			if !conn.Connected() {
				return fmt.Errorf("launcher: %s %s: systemd disconnected while waiting for job", op, unit)
			}
		case res := <-ch:
			if res != "done" {
				return fmt.Errorf("launcher: %s %s: job %s", op, unit, res)
			}
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
