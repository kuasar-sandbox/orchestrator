package store

import (
	"context"
	"errors"

	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

// SetPausing journals the acknowledged gate before capture. A terminal result
// received concurrently wins; rollback never clears that result's ownership.
func (s *Store) SetPausing(ctx context.Context, id, runID string, pausing bool) (bool, error) {
	from, to := types.StateRunning, types.StatePausing
	if !pausing {
		from, to = to, from
	}
	r, err := s.db.ExecContext(ctx, `UPDATE sandboxes SET state=? WHERE id=? AND run_id=? AND state=? AND pause_checkpoint_id='' AND sandbox_result_run_id=''`, string(to), id, runID, string(from))
	if err != nil {
		return false, err
	}
	return sandboxUpdateChanged("set pausing", id, r)
}

// BeginPause persists the capture UUID before dispatch. Resource controllers
// use the same transaction for their obligation and placement.
func (s *Store) BeginPause(ctx context.Context, sb *types.Sandbox, placement *RecoveryPlacement) (bool, error) {
	if sb == nil || sb.State != types.StateRunning || sb.RunID == "" || sb.PauseCheckpointID == "" {
		return false, errors.New("missing running pause owner or capture ID")
	}
	if placement != nil {
		return s.beginResourcePause(ctx, sb, types.StatePausing, *placement)
	}
	r, err := s.db.ExecContext(ctx, `UPDATE sandboxes SET state='pausing', pause_checkpoint_id=?
 WHERE id=? AND instance_id=? AND run_id=? AND state='running' AND sandbox_result_run_id='' AND dead_run_id<>run_id AND resource_obligation=0 AND pause_checkpoint_id=''`, sb.PauseCheckpointID, sb.ID, sb.InstanceID, sb.RunID)
	if err != nil {
		return false, err
	}
	return sandboxUpdateChanged("begin pause", sb.ID, r)
}

// BeginPauseCopy replaces the rejected named attempt without releasing the
// pause gate or changing the original pressure obligation and placement.
func (s *Store) BeginPauseCopy(ctx context.Context, sb *types.Sandbox, id string) (bool, error) {
	if sb == nil || sb.RunID == "" || sb.PauseCheckpointID == "" || id == "" || id == sb.PauseCheckpointID {
		return false, errors.New("invalid pause copy identity")
	}
	r, err := s.db.ExecContext(ctx, `UPDATE sandboxes SET pause_checkpoint_id=?
 WHERE id=? AND instance_id=? AND run_id=? AND state='pausing' AND pause_checkpoint_id=?
    AND pressure_version=? AND resource_obligation=? AND sandbox_result_run_id='' AND dead_run_id<>run_id`,
		id, sb.ID, sb.InstanceID, sb.RunID, sb.PauseCheckpointID, sb.PressureVersion, sb.ResourceObligation)
	if err != nil {
		return false, err
	}
	return sandboxUpdateChanged("begin pause copy", sb.ID, r)
}

// RollbackPause revokes only the obligation created by this attempt. The
// resource_recovery_clear trigger removes its placement in this same write.
func (s *Store) RollbackPause(ctx context.Context, sb *types.Sandbox) (bool, error) {
	if sb == nil || sb.PauseCheckpointID == "" || sb.RunID == "" {
		return false, errors.New("missing pause rollback identity")
	}
	r, err := s.db.ExecContext(ctx, `UPDATE sandboxes SET state='running', pause_checkpoint_id='',
    pressure_version=pressure_version+resource_obligation, pressure_since_ns=0,
    resource_obligation=0, pause_reason=''
 WHERE id=? AND instance_id=? AND run_id=? AND state='pausing' AND pause_checkpoint_id=?
    AND pressure_version=? AND resource_obligation=? AND (resource_obligation=0 OR pause_reason='resource-pressure')
    AND sandbox_result_run_id='' AND dead_run_id<>run_id`,
		sb.ID, sb.InstanceID, sb.RunID, sb.PauseCheckpointID, sb.PressureVersion, sb.ResourceObligation)
	if err != nil {
		return false, err
	}
	return sandboxUpdateChanged("rollback pause", sb.ID, r)
}
