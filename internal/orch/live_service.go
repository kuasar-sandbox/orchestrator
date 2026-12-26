package orch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"path/filepath"
	"sync"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/launcher"
	"github.com/kuasar-sandbox/orchestrator/internal/livewire"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
)

type publisherSupervisor interface {
	VerifyLiveProcess(context.Context, string, int, string) (launcher.LiveProcess, error)
	LiveGone(context.Context, string, launcher.LiveProcess) (bool, error)
}
type liveService struct {
	o          *Orchestrator
	supervisor publisherSupervisor
	starts     sync.Mutex
	pending    map[string]bool
	wg         sync.WaitGroup
}

// StartLiveService always reconciles sessions retained across restarts,
// including when listening has since been disabled.
func (o *Orchestrator) StartLiveService(parent context.Context) (func(), error) {
	cfg := o.cfg.Checkpoint.LiveListen
	cfg.Defaults()
	if err := cfg.Validate(o.cfg.Cluster.NodeLink.Endpoint != ""); err != nil {
		return nil, err
	}
	supervisor, ok := o.lc.(publisherSupervisor)
	if !ok {
		return nil, errors.New("Live publisher requires systemd supervision")
	}
	service := &liveService{o: o, supervisor: supervisor, pending: map[string]bool{}}
	// Startup reconciliation may queue cleanup even if a subsequent
	// listener setup step fails. Drain these workers on startup errors.
	started := false
	defer func() {
		if !started {
			service.wg.Wait()
		}
	}()
	if err := service.reconcile(parent); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(parent)
	if cfg.Enabled {
		addr, err := net.ResolveTCPAddr("tcp", cfg.Addr)
		if err != nil {
			cancel()
			return nil, err
		}
		listener, err := net.ListenTCP("tcp", addr)
		if err != nil {
			cancel()
			return nil, err
		}
		timeout, _ := time.ParseDuration(cfg.HandshakeTimeout)
		context.AfterFunc(ctx, func() { listener.Close() })
		service.wg.Go(func() {
			slots := make(chan struct{}, cfg.MaxHandshakes)
			for {
				conn, err := listener.AcceptTCP()
				if err != nil {
					return
				}
				deadline := time.Now().Add(timeout)
				conn.SetDeadline(deadline)
				select {
				case slots <- struct{}{}:
					service.wg.Go(func() {
						defer func() { <-slots }()
						defer conn.Close()
						op, done := context.WithDeadline(ctx, deadline)
						defer done()
						if status := service.admit(op, conn, deadline); status != 0 {
							livewire.Reject(conn, status)
						}
					})
				default:
					conn.SetWriteDeadline(time.Now().Add(20 * time.Millisecond))
					livewire.Reject(conn, 503)
					conn.Close()
				}
			}
		})
	}
	service.wg.Go(func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := service.reconcile(ctx); err != nil && ctx.Err() == nil {
					o.log.Warn("Live publication reconciliation deferred", "err", err)
				}
			}
		}
	})
	started = true
	return func() { cancel(); service.wg.Wait() }, nil
}

func (s *liveService) reconcile(ctx context.Context) error {
	list, err := s.o.st.LiveSessions(ctx)
	if err != nil {
		return err
	}
	for _, l := range list {
		s.starts.Lock()
		pending := s.pending[l.ID]
		s.starts.Unlock()
		if pending {
			continue
		}
		gone, err := s.supervisor.LiveGone(ctx, l.Unit, launcher.LiveProcess{PID: l.PID, Boot: l.Boot, Invocation: l.Invocation, StartTicks: l.StartTicks})
		if err != nil {
			return err
		}
		if !gone {
			continue
		}
		if err := s.finishLiveSession(ctx, l.SandboxID, l); err != nil {
			return err
		}
	}
	return nil
}

// Release capacity in the guarded store transaction. An unrelated SID can
// hold its lifecycle lock for the duration of a slow storage operation.
func (s *liveService) finishLiveSession(ctx context.Context, sid string, l store.LiveSession) error {
	o := s.o
	// Acquire the cleanup guard before removing the durable session. The
	// asynchronous lookup can wait on the SID lock after the last reader
	// disappears and must keep a maintenance seal from racing that handoff.
	finish, err := o.acceptedOps.Begin(ctx)
	if err != nil {
		return err
	}
	removed, err := o.st.FinishLive(ctx, l)
	if err != nil || !removed {
		finish()
		return err
	}
	// Only the last reader of a logically deleted checkpoint needs a
	// fresh cleanup pass. Recheck the current incarnation in the worker.
	s.wg.Go(func() {
		defer finish()
		unlock := o.lifecycle.Lock(sid)
		defer unlock()
		sb, err := o.st.Get(ctx, sid)
		if err != nil {
			if ctx.Err() == nil {
				o.log.Warn("Live checkpoint cleanup deferred", "sid", sid, "err", err)
			}
			return
		}
		if sb == nil || sb.InstanceID != l.InstanceID {
			return
		}
		switch sb.State {
		case types.StatePaused:
			o.startPausedCleanupRetry(sid)
		case types.StateRunning:
			o.requestDiskCheckpointRelease(sid)
		}
	})
	return nil
}

func (s *liveService) admit(ctx context.Context, conn *net.TCPConn, deadline time.Time) int {
	o := s.o
	finish, ok := o.BeginMaintenanceWrite()
	if !ok {
		return 503
	}
	defer finish()
	cfg := o.cfg.Checkpoint.LiveListen
	cfg.Defaults()
	c, err := livewire.Accept(conn, cfg.AdvertisedAddr)
	if err != nil {
		return 400
	}
	p, err := o.st.LiveByExport(ctx, c.ExportID)
	if errors.Is(err, store.ErrLiveClosed) {
		return 404
	}
	if err != nil {
		return 503
	}
	sb, err := o.st.Get(ctx, p.SandboxID)
	if err != nil {
		return 503
	}
	if sb == nil || sb.InstanceID != p.InstanceID {
		return 404
	}
	if err = c.Authenticate(conn, sb.APISecret); err != nil {
		if errors.Is(err, livewire.ErrDenied) {
			return 403
		}
		return 400
	}
	if !p.Active(time.Now().UnixMilli()) {
		return 404
	}
	var f frozenLive
	if json.Unmarshal(p.Plan, &f) != nil || f.Plan.Version != 1 {
		return 503
	}
	expected, err := f.view(c.View, c.Disk)
	if err != nil {
		return 404
	}
	raw, err := liveViewBytes(expected)
	if err != nil {
		return 503
	}
	dir, err := o.ownedLocalArtifactDir(sb, f.Source)
	if err != nil {
		return 503
	}
	// The planning helper inherits the conductor's cwd. The independent
	// publisher starts in RunRoot, so resolve the same file before reserving.
	manifestConfig := o.cfg.ManifestConfig
	if manifestConfig != "" && !filepath.IsAbs(manifestConfig) {
		manifestConfig, err = filepath.Abs(manifestConfig)
		if err != nil {
			return 503
		}
	}
	root := f.Source.Ref
	if c.View != "whole" && f.Source.Kind == types.ResumeSourceSnapshot {
		root = f.Source.SandboxRef
	}
	s.starts.Lock()
	l, err := o.st.ReserveLive(ctx, p, c.View, c.Disk, cfg.MaxSessions)
	if err == nil {
		s.pending[l.ID] = true
	}
	s.starts.Unlock()
	if errors.Is(err, store.ErrLiveClosed) {
		return 404
	}
	if err != nil {
		return 503
	}
	defer func() { s.starts.Lock(); delete(s.pending, l.ID); s.starts.Unlock() }()
	listener, err := net.ListenUnix("unix", livewire.Socket(l.ID))
	if err != nil {
		return 503
	}
	defer listener.Close()
	listener.SetDeadline(deadline)
	if err = o.lc.Start(ctx, l.Unit); err != nil {
		return 503
	}
	control, err := listener.AcceptUnix()
	if err != nil {
		return 503
	}
	defer control.Close()
	control.SetDeadline(deadline)
	pid, invocation, err := livewire.Hello(control)
	if err != nil {
		return 503
	}
	identity, err := s.supervisor.VerifyLiveProcess(ctx, l.Unit, pid, invocation)
	if err != nil {
		return 503
	}
	l.PID, l.Invocation, l.Boot, l.StartTicks = identity.PID, identity.Invocation, identity.Boot, identity.StartTicks
	if err = o.st.IdentifyLive(ctx, l); err != nil {
		return 503
	}
	launch := livewire.Launch{Binary: o.executables.SandboxCtl(), Directory: dir, ManifestConfig: manifestConfig, ManifestKey: sb.ManifestKey, Root: root, Disk: c.Disk}
	selection := live.GateSelection{SandboxID: p.SandboxID, CheckpointID: p.CheckpointID, DiskName: c.Disk}
	if err = livewire.Transfer(control, conn, launch, selection, deadline); err != nil {
		return 503
	}
	ready, _, err := live.ReadGate(control, live.GateReady)
	if err != nil || !bytes.Equal(ready, raw) {
		return 503
	}
	response, err := c.Success(sb.APISecret, raw)
	if err != nil {
		return 503
	}
	if err = o.st.AdmitLive(ctx, l); err != nil {
		if errors.Is(err, store.ErrLiveClosed) {
			return 404
		}
		return 503
	}
	grant, err := live.EncodeGate(live.GateGo, response, deadline)
	if err != nil {
		return 503
	}
	// From the first attempted GO write the child owns the response. A lost
	// acknowledgement cannot authorize a second response or another session.
	_, _ = control.Write(grant)
	return 0
}
