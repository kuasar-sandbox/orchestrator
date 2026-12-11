package orch

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/idleclock"
	"github.com/kuasar-sandbox/orchestrator/internal/routesync"
	"github.com/kuasar-sandbox/orchestrator/internal/sandboxcfg"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

type reservePausePlacement func() (*store.RecoveryPlacement, error)

// The caller holds the SID lifecycle lock. Wake is queued behind this entire
// operation, including atomic publication of a retained checkpoint ID.
func (o *Orchestrator) preparePause(ctx context.Context, sb *types.Sandbox, request sandboxcfg.CaptureRequest, pressure reservePausePlacement) (retErr error) {
	if o.pauseBarriers == nil {
		return api.ErrProxyUnavailable
	}
	started := time.Now()
	barrier, err := o.pauseBarriers.BeginProxyPauseBarrier()
	if err != nil {
		return errors.Join(api.ErrProxyUnavailable, err)
	}
	defer barrier.Cancel()
	if request.IdleSinceBootNS > 0 {
		single, ok := barrier.(interface{ RequireSingleProxy() error })
		if !ok {
			return api.ErrProxyUnavailable
		}
		if err := single.RequireSingleProxy(); err != nil {
			return errors.Join(api.ErrProxyUnavailable, err)
		}
	}
	pending := cloneSandbox(sb)
	pending.State = types.StatePausing
	o.pauseMu.Lock()
	if o.pausePreparing == nil {
		o.pausePreparing = make(map[string]*types.Sandbox)
	}
	o.pausePreparing[sb.ID] = pending
	o.pauseMu.Unlock()
	defer func() {
		o.pauseMu.Lock()
		delete(o.pausePreparing, sb.ID)
		o.pauseMu.Unlock()
		if retErr != nil {
			current, err := o.st.Get(context.WithoutCancel(ctx), sb.ID)
			if err == nil && current != nil {
				o.publishUpsert(current)
			}
		}
	}()
	// This ordinary upsert also covers new/reconnecting subscriptions. It is
	// followed by the synchronous worker sample on each existing ordered stream.
	o.publishUpsert(pending)
	o.fanout(routesync.Event{Kind: routesync.TypePauseBarrier, BarrierID: barrier.ID(), Route: o.routeEntry(pending)})
	waitCtx, cancel := context.WithTimeout(ctx, o.cfg.ParkTimeoutDur())
	defer cancel()
	if err := barrier.Wait(waitCtx); err != nil {
		return errors.Join(api.ErrProxyUnavailable, err)
	}
	if err := waitCtx.Err(); err != nil {
		return errors.Join(api.ErrProxyUnavailable, err)
	}
	activity := barrier.Activity()
	if request.IfIdle {
		activity = withHoldActivity(activity, o.projectHold(sb))
	}
	if activity.Error != "" {
		return api.ErrProxyUnavailable
	}
	o.log.Info("pause proxy activity", "sid", sb.ID, "if_idle", request.IfIdle, "activity", activity.Activity, "handshake_ms", float64(time.Since(started))/1e6)
	if request.IfIdleSince != nil || request.IdleSinceBootNS != 0 {
		if err := checkIdleEvidence(activity, request); err != nil {
			if request.IdleSinceBootNS == 0 && errors.Is(err, api.ErrProxyUnavailable) {
				o.log.Warn("pause continuous idle unavailable", "sid", sb.ID, "if_idle_since", request.IfIdleSince, "evidence", activity.Evidence)
			}
			return &idlePauseRejection{cause: err, activity: activity, received: o.idleTime()}
		}
	} else if request.IfIdle && !activity.Idle() {
		return api.ErrSandboxBusy
	}

	if err := barrier.Commit(); err != nil {
		return errors.Join(api.ErrProxyUnavailable, err)
	}
	id, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("allocate pause checkpoint: %w", err)
	}
	sb.PauseCheckpointID = id.String()
	var placement *store.RecoveryPlacement
	if pressure != nil {
		placement, err = pressure()
		sb.PressureSinceUnixNano = time.Now().UnixNano()
		if err != nil {
			return err
		}
	}
	changed, err := o.st.BeginPause(ctx, sb, placement)
	if err != nil || !changed {
		if placement != nil {
			o.memoryPressure.Load().state.ObserveObligation(sb.ID, sb.PressureVersion+1, "", false)
		}
		if err != nil {
			return err
		}
		return fmt.Errorf("%w: pause runner changed", api.ErrSandboxChanged)
	}
	sb.State = types.StatePausing
	if placement != nil {
		sb.ResourceObligation, sb.PauseReason = true, types.PauseReasonResource
		sb.PressureVersion++
	}
	o.cache(sb)
	o.observeSandboxUpsert(sb)
	return nil
}

// Kept internal: the automatic scheduler can distinguish a synchronously busy
// sample from an idle sample whose last-zero time changed while stats lagged.
type idlePauseRejection struct {
	cause    error
	activity routesync.PauseAck
	received idleclock.Point
}

func (e *idlePauseRejection) Error() string { return e.cause.Error() }
func (e *idlePauseRejection) Unwrap() error { return e.cause }
