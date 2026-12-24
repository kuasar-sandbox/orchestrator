package launcher

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/coreos/go-systemd/v22/dbus"
)

// go-systemd uses separate request and signal connections. A broken signal
// connection also makes the pair unusable for job completion.
type systemdConn interface {
	Connected() bool
	Close()
	StartUnitContext(context.Context, string, string, chan<- string) (int, error)
	StopUnitContext(context.Context, string, string, chan<- string) (int, error)
	ResetFailedUnitContext(context.Context, string) error
	ReloadContext(context.Context) error
	ListUnitsByPatternsContext(context.Context, []string, []string) ([]dbus.UnitStatus, error)
	GetUnitPropertiesContext(context.Context, string) (map[string]any, error)
	GetUnitTypePropertiesContext(context.Context, string, string) (map[string]any, error)
	ListJobsContext(context.Context) ([]dbus.JobStatus, error)
}

const reconnectTimeout = 2 * time.Second

// connection returns either a usable generation, the one outstanding dial,
// or a cached error. Never block a pool's event loop on D-Bus I/O.
func (s *Systemd) connection() (systemdConn, <-chan struct{}, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx.Err() != nil {
		return nil, nil, s.ctx.Err()
	}
	if s.conn != nil && s.conn.Connected() {
		return s.conn, nil, nil
	}
	if s.dialing != nil {
		return nil, s.dialing, nil
	}
	if time.Now().Before(s.retryAt) {
		return nil, nil, s.lastErr
	}
	done := make(chan struct{})
	if s.connCancel != nil {
		s.connCancel()
		s.connCancel = nil
	}
	old := s.conn
	s.conn, s.dialing = nil, done
	go s.reconnect(old, done)
	return nil, done, nil
}

func (s *Systemd) reconnect(old systemdConn, done chan struct{}) {
	if old != nil {
		old.Close()
	}
	// go-systemd retains the dial context for the lifetime of both sockets.
	// Neither a caller's cancellation nor a setup deadline may kill a healthy pair.
	ctx, cancel := context.WithCancel(s.ctx)
	timer := time.AfterFunc(reconnectTimeout, cancel)
	conn, err := s.dial(ctx)
	if !timer.Stop() {
		err = context.DeadlineExceeded
	}
	if err == nil && !conn.Connected() {
		err = errors.New("new systemd connection already closed")
	}
	s.mu.Lock()
	if s.ctx.Err() != nil {
		err = s.ctx.Err()
	}
	if err == nil {
		s.conn = conn
		s.connCancel = cancel
		s.lastErr = nil
	} else {
		s.lastErr = fmt.Errorf("launcher: reconnect systemd: %w", err)
		s.retryAt = time.Now().Add(time.Second)
	}
	s.dialing = nil
	close(done)
	s.mu.Unlock()
	if err != nil {
		cancel()
		if conn != nil {
			conn.Close()
		}
	}
}

// ConnectionReady lets the run pool initiate recovery without reserving a
// new unit name for every tick while systemd is down.
func (s *Systemd) ConnectionReady() bool {
	conn, _, _ := s.connection()
	return conn != nil
}

func (s *Systemd) acquire(ctx context.Context) (systemdConn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conn, done, err := s.connection()
	if done == nil {
		return conn, err
	}
	wait, cancel := context.WithTimeout(ctx, reconnectTimeout)
	defer cancel()
	select {
	case <-wait.Done():
		return nil, wait.Err()
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	case <-done:
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx.Err() != nil {
		return nil, s.ctx.Err()
	}
	if s.lastErr != nil {
		return nil, s.lastErr
	}
	if s.conn == nil || !s.conn.Connected() {
		return nil, errors.New("launcher: systemd disconnected during recovery")
	}
	return s.conn, nil
}

// EnsureConnected is the synchronous admission check for a new launch.
func (s *Systemd) EnsureConnected(ctx context.Context) error {
	_, err := s.acquire(ctx)
	return err
}

// Read operations can be repeated once on a new generation. Never replay
// a mutating request after dispatch: the manager may have accepted the job.
func (s *Systemd) read(ctx context.Context, fn func(systemdConn) error) error {
	conn, err := s.acquire(ctx)
	if err != nil {
		return err
	}
	err = fn(conn)
	if err == nil || conn.Connected() {
		return err
	}
	conn, err = s.acquire(ctx)
	if err != nil {
		return err
	}
	return fn(conn)
}
