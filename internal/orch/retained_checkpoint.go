package orch

import (
	"context"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

func (o *Orchestrator) ListCheckpoints(ctx context.Context, apiKey, sid string) ([]api.CheckpointInfo, error) {
	// Read only durable metadata, without waiting for capture, publication or
	// physical cleanup to release lifecycle/source-operation locks.
	sb, err := o.Get(ctx, sid, apiKey)
	if err != nil {
		return nil, err
	}
	for {
		checkpoints, err := o.st.Checkpoints(ctx, sid)
		if err != nil {
			return nil, err
		}
		states, err := o.st.LiveStates(ctx, sid)
		if err != nil {
			return nil, err
		}
		// Revalidate ownership and the immutable incarnation after both
		// reads. Deletion is terminal for this incarnation. Retry once if
		// its tombstones could have committed after the counters were read.
		current, err := o.Get(ctx, sid, apiKey)
		if err != nil {
			return nil, err
		}
		if current.InstanceID != sb.InstanceID {
			return nil, api.ErrNotFound
		}
		if sb.State != types.StateDeleting && current.State == types.StateDeleting {
			sb = current
			continue
		}
		return o.checkpointList(current, checkpoints, states), nil
	}
}

func (o *Orchestrator) checkpointList(current *types.Sandbox, checkpoints []types.SandboxCheckpoint, states map[string]store.LivePublication) []api.CheckpointInfo {
	now := time.Now().UnixMilli()
	// Keep the ordinary durable list on nodes without Live publication.
	// A listener may be disabled while old publications are draining.
	draining := current.State == types.StateDeleting && (o.cfg.Checkpoint.LiveListen.Enabled || len(states) > 0)
	out := make([]api.CheckpointInfo, 0, len(checkpoints))
	for _, checkpoint := range checkpoints {
		p := states[checkpoint.ID]
		// The parent has logically removed all its checkpoints. Keep
		// reporting draining publications with their original tombstone
		// time, never advertise an unpinned sibling as selectable.
		if draining && p.DeletingAt == 0 {
			continue
		}
		if p.ExportID == "" && !o.cfg.Checkpoint.LiveListen.Enabled {
			out = append(out, api.CheckpointInfo{CheckpointID: checkpoint.ID, Memory: checkpoint.Source.Kind == types.ResumeSourceSnapshot})
			continue
		}
		out = append(out, api.CheckpointInfo{
			Live: p.Active(now), LiveState: p.State(now), LiveExpiresAt: types.LiveTime(p.ExpiresAt), LiveMaxSessions: p.MaxSessions, LiveStarting: p.Starting, LiveSessions: p.Sessions, Deleting: p.DeletingAt != 0, DeletingAt: types.LiveTime(p.DeletingAt),
			CheckpointID: checkpoint.ID,
			Memory:       checkpoint.Source.Kind == types.ResumeSourceSnapshot,
		})
	}
	return out
}

func (o *Orchestrator) DeleteCheckpoint(ctx context.Context, apiKey, sid, checkpointID string) error {
	ctx, unlock, err := o.lockLifecycleMutation(ctx, sid)
	if err != nil {
		return err
	}
	defer unlock()
	sb, err := o.st.Get(ctx, sid)
	if err != nil {
		return err
	}
	if !ownsSandbox(sb, apiKey) {
		return api.ErrNotFound
	}
	if sb.State == types.StateDeleting {
		return api.ErrSandboxChanged
	}
	changed, err := o.st.DeleteCheckpoint(ctx, sid, checkpointID)
	if err != nil {
		return err
	}
	if !changed {
		return api.ErrNotFound
	}
	o.cleanupConsumedCheckpoint(ctx, sb)
	return nil
}

// Logical consumption releases the quota. Physical artifacts remain owned by
// the sandbox and are collected online or by its next offline cleanup. Its
// current ResumeSource may still require the same files after consumption.
func (o *Orchestrator) cleanupConsumedCheckpoint(ctx context.Context, sb *types.Sandbox) {
	if sb.State == types.StatePaused {
		if err := o.cleanupCheckpoint(ctx, sb); err != nil {
			o.log.Warn("consumed checkpoint cleanup deferred", "sid", sb.ID, "err", err)
		}
	}
	o.requestDiskCheckpointRelease(sb.ID)
}
