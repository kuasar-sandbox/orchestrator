package orch

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/sandboxcfg"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
)

// A capture decision belongs to one uninterrupted lifecycle lock. It carries
// the capability result into permit preparation without probing the runtime
// again. Callers discard it whenever they release that lock to wait.
type captureAdmissionKey struct{}
type captureAdmissionState struct {
	sid, instanceID, runID string
	checked, pending       bool
	retentionSupported     *bool
}

func withCaptureAdmission(ctx context.Context) context.Context {
	if _, ok := ctx.Value(captureAdmissionKey{}).(*captureAdmissionState); ok {
		return ctx
	}
	return context.WithValue(ctx, captureAdmissionKey{}, &captureAdmissionState{})
}
func captureAdmissionFor(ctx context.Context, sb *types.Sandbox) *captureAdmissionState {
	v, _ := ctx.Value(captureAdmissionKey{}).(*captureAdmissionState)
	if v == nil || sb == nil {
		return nil
	}
	if v.checked && (v.sid != sb.ID || v.instanceID != sb.InstanceID || v.runID != sb.RunID) {
		return nil
	}
	return v
}
func rememberCaptureAdmission(ctx context.Context, sb *types.Sandbox, pending bool, supported *bool) {
	if v := captureAdmissionFor(ctx, sb); v != nil {
		v.sid, v.instanceID, v.runID = sb.ID, sb.InstanceID, sb.RunID
		v.checked, v.pending, v.retentionSupported = true, pending, supported
	}
}

// Capture capability is checked under the same lifecycle/source grant as
// the new intent. Historical RAM does not make this admission wait.
func (o *Orchestrator) lockPauseAdmission(ctx context.Context, sid string, request sandboxcfg.CaptureRequest, validate func(*types.Sandbox) error) (context.Context, func(), *types.Sandbox, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var expectedInstance, expectedRun string
	for {
		guardCtx, unlock, err := o.lockLifecycleMutation(ctx, sid)
		if err != nil {
			return ctx, nil, nil, err
		}
		sb, err := o.st.Get(guardCtx, sid)
		if err == nil && expectedRun != "" && (sb == nil || sb.InstanceID != expectedInstance || sb.RunID != expectedRun) {
			err = api.ErrPauseRunChanged
		}
		if err == nil && validate != nil {
			err = validate(sb)
		}
		pending := false
		if err == nil && sb != nil && sb.State == types.StateRunning {
			guardCtx = context.WithValue(guardCtx, captureAdmissionKey{}, &captureAdmissionState{})
			pending, err = o.captureMemorySavePending(guardCtx, sb, request, true)
		}
		if err != nil {
			unlock()
			return ctx, nil, nil, err
		}
		if !pending {
			return guardCtx, unlock, sb, nil
		}
		expectedInstance, expectedRun = sb.InstanceID, sb.RunID
		unlock()
		// Wait with the guest running and no lifecycle/source grant. Recheck
		// the exact run before admitting the capture after ownership arrives.
		if _, err = o.previousMemorySavePending(ctx, sb, false, true, request.Kind == types.CaptureSandbox); err != nil {
			return ctx, nil, nil, err
		}
	}
}

// Only an operation that may retain another frozen generation needs this
// admission barrier. Disk export and a known legacy parent keep their existing
// synchronous path. Unknown parent/runtime capability remains conservative.
func (o *Orchestrator) captureMemorySavePending(ctx context.Context, sb *types.Sandbox, request sandboxcfg.CaptureRequest, noWait bool) (bool, error) {
	if sb == nil || sb.InstanceID == "" || sb.RunID == "" {
		return false, nil
	}
	if plan := captureAdmissionFor(ctx, sb); noWait && plan != nil && plan.checked {
		return plan.pending, nil
	}
	if sb != nil {
		o.runSessionsMu.Lock()
		parent := o.runSessions[runSessionKey{kind: runKindSandbox, runID: sb.RunID}]
		legacy := parent != nil && !parent.holderRetirement
		o.runSessionsMu.Unlock()
		if legacy {
			supported := false
			rememberCaptureAdmission(ctx, sb, false, &supported)
			return false, nil
		}
	}
	return o.previousMemorySavePending(ctx, sb, noWait, true, request.Kind == types.CaptureSandbox)
}

func (o *Orchestrator) previousMemorySavePending(ctx context.Context, sb *types.Sandbox, noWait bool, forCapture ...bool) (bool, error) {
	if sb == nil {
		return false, nil
	}
	// Pre-checkpoint legacy rows cannot own a new managed holder. A retained
	// resource receipt still fences them, including a restored older base.
	if sb.InstanceID == "" || sb.RunID == "" {
		return o.retainedMemoryPending(ctx, sb.ID)
	}
	read := o.captureStateReader
	if read == nil {
		read = ctl.ReadCaptureState
	}
	if noWait {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
	}
	state, err := read(ctx, filepath.Join(sb.RunDir, "ctl.sock"), ctl.CaptureStateQuery{
		SandboxID: sb.ID, InstanceID: sb.InstanceID, RunID: sb.RunID,
		NoWaitForPreviousMemorySave: noWait, ForCapture: len(forCapture) != 0 && forCapture[0],
	})
	if errors.Is(err, ctl.ErrCaptureStateUnsupported) {
		if len(forCapture) != 0 && forCapture[0] {
			supported := false
			rememberCaptureAdmission(ctx, sb, false, &supported)
			return false, nil // This legacy runtime cannot create a new holder.
		}
		pending, pendingErr := o.retainedMemoryPending(ctx, sb.ID)
		if pendingErr != nil {
			return false, pendingErr
		}
		if pending {
			return true, api.ErrPreviousMemorySavePending
		}
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if state.SandboxID != sb.ID || state.InstanceID != sb.InstanceID || state.RunID != sb.RunID {
		return false, api.ErrPauseRunChanged
	}
	if len(forCapture) != 0 && forCapture[0] {
		if state.LifecycleVersion != ctl.CheckpointLifecycleVersion {
			return false, fmt.Errorf("capture requires checkpoint lifecycle v%d", ctl.CheckpointLifecycleVersion)
		}
		if len(forCapture) > 1 && forCapture[1] && state.DiskRetentionSupported != nil {
			state.RetentionSupported = state.DiskRetentionSupported
		}
		state.Pending = state.DisksPending
		rememberCaptureAdmission(ctx, sb, state.DisksPending, state.RetentionSupported)
	}
	return state.Pending, nil
}

func (o *Orchestrator) retainedMemoryPending(ctx context.Context, sid string) (bool, error) {
	state, err := o.retirementResourceState()
	if err != nil {
		return true, err
	}
	if state != nil {
		if pending, err := state.UnsettledClients(sid); err != nil {
			return true, err
		} else if pending {
			return true, nil
		}
	}
	rows, err := o.st.RunPoolOwnerships(ctx)
	if err != nil {
		return false, err
	}
	for _, row := range rows {
		if row.TaskID != sid || row.RetirementOperationID == "" {
			continue
		}
		record, err := o.readRunCapture(ctx, row)
		if err != nil || record == nil || !record.Aborted && !record.RAMReleased {
			// Unknown is not ready. Leave the durable owner for reconciliation.
			return true, nil
		}
	}
	return false, nil
}

// A new runtime must explicitly understand the SID-wide predecessor obligation
// before it becomes publicly running. This also covers static deployments and
// restoring an older base with a downgraded runtime executable.
func (o *Orchestrator) requirePreviousMemorySaveSupport(ctx context.Context, sb *types.Sandbox) error {
	pending, err := o.retainedMemoryPending(ctx, sb.ID)
	if err != nil || !pending {
		return err
	}
	read := o.captureStateReader
	if read == nil {
		read = ctl.ReadCaptureState
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	state, err := read(ctx, filepath.Join(sb.RunDir, "ctl.sock"), ctl.CaptureStateQuery{
		SandboxID: sb.ID, InstanceID: sb.InstanceID, RunID: sb.RunID, NoWaitForPreviousMemorySave: true,
	})
	if err != nil {
		return fmt.Errorf("resume requires previous memory save support: %w", err)
	}
	if state.SandboxID != sb.ID || state.InstanceID != sb.InstanceID || state.RunID != sb.RunID {
		return api.ErrPauseRunChanged
	}
	if state.LifecycleVersion != ctl.CheckpointLifecycleVersion {
		return fmt.Errorf("resume requires checkpoint lifecycle v%d", ctl.CheckpointLifecycleVersion)
	}
	return nil
}
