package orch

import (
	"context"
	"fmt"
	"sync"

	"github.com/kuasar-sandbox/orchestrator/internal/configsock"
)

// Admission and maintenance transitions share one linearization point.
// The guard is held for admission, never for an entire request or task.
type maintenanceGate struct {
	mu     sync.Mutex
	phase  string
	active int
}

func (m *maintenanceGate) begin(fresh bool) (func(), bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.phase == configsock.MaintenanceSealed || fresh && m.phase == configsock.MaintenanceDraining {
		return nil, false
	}
	m.active++
	return m.finish, true
}

func (m *maintenanceGate) finish() {
	m.mu.Lock()
	m.active--
	m.mu.Unlock()
}

func (o *Orchestrator) BeginMaintenanceWrite() (func(), bool) {
	return o.maintenance.begin(false)
}

// RestoreMaintenance runs before the first listener or scheduler is started.
func (o *Orchestrator) RestoreMaintenance(ctx context.Context) error {
	phase, err := o.st.MaintenancePhase(ctx)
	if err != nil {
		return err
	}
	switch phase {
	case configsock.MaintenanceRunning, configsock.MaintenanceDraining, configsock.MaintenanceSealed:
	default:
		return fmt.Errorf("unknown durable maintenance phase %q", phase)
	}
	if phase != configsock.MaintenanceRunning && o.cfg.Cluster.NodeLink.Endpoint != "" {
		return fmt.Errorf("release standalone maintenance before enabling node link")
	}
	o.maintenance.phase = phase
	return nil
}

func (g *acceptedOperationGroup) count() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.active
}

// A non-nil error can never confer permission to stop the node. In particular,
// only a successful seal, not an earlier status snapshot, can close the race
// with a concurrent pause, export, destructive operation or new Live session.
func (o *Orchestrator) Maintenance(ctx context.Context, target string) (configsock.MaintenanceStatus, error) {
	m := &o.maintenance
	m.mu.Lock()
	defer m.mu.Unlock()
	phase := m.phase
	if phase == "" {
		phase = configsock.MaintenanceRunning
	}
	status := configsock.MaintenanceStatus{Phase: phase}
	if o.cfg.Cluster.NodeLink.Endpoint != "" {
		return status, configsock.ErrMaintenanceConflict
	}

	b, err := o.st.MaintenanceBlockers(ctx)
	if err != nil {
		return status, err
	}
	status.Sandboxes = b.Sandboxes
	status.QueuedBuilds = b.QueuedBuilds
	status.RunningBuilds = b.RunningBuilds
	status.Builds = b.QueuedBuilds + b.RunningBuilds
	status.OwnedRuns = b.OwnedRuns
	status.LivePublications = b.LivePublications
	status.LiveSessions = b.LiveSessions
	status.Inflight = m.active + o.acceptedOps.count() + o.buildOps.count() + o.deleteOps.count()
	o.launches.mu.Lock()
	status.Inflight += len(o.launches.m)
	o.launches.mu.Unlock()
	o.exports.mu.Lock()
	status.Inflight += len(o.exports.active)
	o.exports.mu.Unlock()
	o.runEndMu.Lock()
	status.Inflight += len(o.runEndActive)
	o.runEndMu.Unlock()
	o.diskReleaseMu.Lock()
	status.Inflight += len(o.diskReleaseActive)
	o.diskReleaseMu.Unlock()
	empty := status.Sandboxes+status.Builds+status.OwnedRuns+status.LiveSessions+status.LivePublications+status.Inflight == 0
	status.Drained = phase != configsock.MaintenanceRunning && empty

	switch target {
	case "", phase:
		return status, nil
	case configsock.MaintenanceSealed:
		if phase != configsock.MaintenanceDraining || !empty {
			return status, configsock.ErrMaintenanceConflict
		}
	case configsock.MaintenanceDraining:
		if phase == configsock.MaintenanceSealed {
			return status, nil
		}
	case configsock.MaintenanceRunning:
	default:
		return status, configsock.ErrMaintenanceConflict
	}
	if err := o.st.CommitMaintenancePhase(ctx, phase, target); err != nil {
		return status, err
	}
	m.phase = target
	status.Phase = target
	status.Drained = target != configsock.MaintenanceRunning && empty
	return status, nil
}
