package orch

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
)

// The pinned ctl SDK predates the optional per-checkpoint fields. Use the
// existing framing and message types. A legacy run-wide response is never
// evidence that an individual attempt left a usable runtime.
func readPauseOutcome(ctx context.Context, sb *types.Sandbox) (string, error) {
	if sb.ID == "" || sb.InstanceID == "" || sb.RunID == "" || sb.PauseCheckpointID == "" || sb.RunDir == "" {
		return "", errors.New("missing pause outcome identity")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	c, err := (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(sb.RunDir, "ctl.sock"))
	if err != nil {
		return "", err
	}
	defer c.Close()
	stop := context.AfterFunc(ctx, func() { _ = c.Close() })
	defer stop()
	var req struct {
		Type  string `json:"type"`
		Query struct {
			ctl.CaptureStateQuery
			CheckpointID string `json:"checkpoint_id"`
		} `json:"capture_state_query"`
	}
	req.Type = ctl.TypeCaptureStateRequest
	req.Query.CaptureStateQuery = ctl.CaptureStateQuery{SandboxID: sb.ID, InstanceID: sb.InstanceID, RunID: sb.RunID, NoWaitForPreviousMemorySave: true}
	req.Query.CheckpointID = sb.PauseCheckpointID
	if err := ctl.WriteMessage(c, req); err != nil {
		return "", err
	}
	var resp struct {
		Type  string `json:"type"`
		State struct {
			ctl.CaptureState
			CheckpointID   string `json:"checkpoint_id"`
			RuntimeOutcome string `json:"runtime_outcome"`
		} `json:"capture_state"`
	}
	if err := ctl.ReadMessage(c, &resp); err != nil {
		return "", err
	}
	s := resp.State
	if resp.Type != ctl.TypeCaptureStateResponse || s.LifecycleVersion != ctl.CheckpointLifecycleVersion || s.SandboxID != sb.ID || s.InstanceID != sb.InstanceID || s.RunID != sb.RunID || s.CheckpointID != sb.PauseCheckpointID {
		return "", errors.New("missing or mismatched pause outcome")
	}
	switch s.RuntimeOutcome {
	case "unchanged", "recovered", "recovering", "unknown", "terminating":
		return s.RuntimeOutcome, nil
	default:
		return "", errors.New("invalid pause outcome")
	}
}

// A systemd unit on its own can be a parent waiting to reap a failed
// child. Conversely a response can race the start of unit teardown.
func (o *Orchestrator) pauseRuntime(ctx context.Context, sb *types.Sandbox) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if sb.ExecutionResult != nil || sb.DeadRunID == sb.RunID || sb.PauseCheckpointID == "" {
		return "terminating", nil
	}
	o.runEndMu.Lock()
	retry := o.runEndActive[sb.RunID]
	proven := retry != nil && retry.unstartedAttempt == sb.PauseCheckpointID
	o.runEndMu.Unlock()
	read := o.pauseOutcomeReader
	if read == nil {
		read = readPauseOutcome
	}
	outcome := "unchanged"
	var readErr error
	if !proven {
		outcome, readErr = read(ctx, sb)
	}
	unit, err := o.resolveRunUnit(ctx, runKindSandbox, sb.RunID)
	if err != nil {
		return "", err
	}
	if unit == "" {
		return "terminating", nil
	}
	units, err := o.lc.List(ctx, unit)
	if err != nil {
		return "", err
	}
	for _, u := range units {
		if u.Name != unit {
			continue
		}
		if u.ActiveState == "active" {
			return outcome, readErr
		}
		if builderUnitMayHaveProcesses(u.ActiveState) && outcome != "terminating" {
			return "unknown", readErr
		}
	}
	return "terminating", nil
}

func safePauseOutcome(outcome string) bool { return outcome == "unchanged" || outcome == "recovered" }

// The SID lock is held. Only publish after the exact durable CAS succeeds.
func (o *Orchestrator) rollbackPause(ctx context.Context, sb *types.Sandbox) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	changed, err := o.st.RollbackPause(ctx, sb)
	if err != nil {
		return err
	}
	if !changed {
		return errCaptureOutcomePending
	}
	running := cloneSandbox(sb)
	running.State, running.PauseCheckpointID = types.StateRunning, ""
	if running.ResourceObligation {
		running.PressureVersion++
	}
	running.ResourceObligation, running.PauseReason, running.PressureSinceUnixNano = false, "", 0
	o.cache(running)
	o.publishUpsert(running)
	o.observeSandboxUpsert(running)
	return nil
}

// Retry transient ctl failures on the existing bounded run-end queue.
// Start the grace period on the first inconclusive read, not at capture
// start: a long snapshot must not consume the recovery window.
func (o *Orchestrator) pauseOutcomeExpired(sb *types.Sandbox) bool {
	o.runEndMu.Lock()
	defer o.runEndMu.Unlock()
	w := o.runEndActive[sb.RunID]
	if w == nil {
		return false
	}
	if w.unknownAttempt != sb.PauseCheckpointID {
		w.unknownAttempt, w.unknownSince = sb.PauseCheckpointID, time.Now()
	}
	return time.Since(w.unknownSince) >= 30*time.Second
}

// Only a failure before cmd.Start has no possible runner receipt.
// After dispatch, always re-read the runtime before retrying a failed CAS.
func (o *Orchestrator) retryUnstartedPause(sb *types.Sandbox) {
	o.startSandboxRunEndCheck(sb.RunID)
	o.runEndMu.Lock()
	defer o.runEndMu.Unlock()
	if w := o.runEndActive[sb.RunID]; w != nil {
		w.unstartedAttempt = sb.PauseCheckpointID
	}
}

func (o *Orchestrator) pauseRecoveryDecision(ctx context.Context, sb *types.Sandbox) (safe, terminal bool, err error) {
	outcome, err := o.pauseRuntime(ctx, sb)
	if outcome == "recovering" || safePauseOutcome(outcome) {
		o.runEndMu.Lock()
		if w := o.runEndActive[sb.RunID]; w != nil {
			w.unknownAttempt = ""
		}
		o.runEndMu.Unlock()
	}
	if err == nil && safePauseOutcome(outcome) {
		return true, false, nil
	}
	if outcome == "recovering" || (outcome != "terminating" && !o.pauseOutcomeExpired(sb)) {
		return false, false, errors.Join(errCaptureOutcomePending, err)
	}
	return false, outcome == "terminating" && sb.PauseCheckpointID != "" && sb.DeadRunID != sb.RunID, nil
}

// Called after excluding committed captures, with the SID lock held.
// Never publish running during terminal cleanup, even transiently.
func (o *Orchestrator) reconcilePauseLocked(ctx context.Context, sb *types.Sandbox, retirement *ctl.HostRetirementPermit) error {
	safe, _, err := o.pauseRecoveryDecision(ctx, sb)
	if err != nil {
		return err
	}
	if !safe {
		var release func()
		ctx, release, err = o.trySourceOperation(ctx, sb)
		if err != nil {
			return err
		}
		defer release()
		if err := o.markPauseTerminal(ctx, sb); err != nil {
			return err
		}
	}
	if retirement != nil {
		if err := o.abortCheckpointRetirement(ctx, sb, *retirement); err != nil {
			return err
		}
	}
	if safe {
		return o.rollbackPause(ctx, sb)
	}
	return o.finalizeRunningSandboxDeadLocked(ctx, sb)
}

// Make the decision irreversible before Stop. Its reply can be lost and a
// later worker must never re-advertise a runtime already being torn down.
func (o *Orchestrator) markPauseTerminal(ctx context.Context, sb *types.Sandbox) error {
	if sb.PauseCheckpointID == "" || sb.DeadRunID == sb.RunID || sb.ExecutionResult != nil {
		return nil
	}
	changed, err := o.st.MarkSandboxRunEnded(ctx, sb)
	if err != nil {
		return err
	}
	if !changed {
		return errCaptureOutcomePending
	}
	sb.DeadRunID = sb.RunID
	return nil
}
