package orch

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/launcher"
	"github.com/kuasar-sandbox/orchestrator/internal/nodepath"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/vswitch"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
)

// acceptSandboxDeleteLocked commits the only durable delete acceptance point.
// The caller holds the sandbox lifecycle lock. The local cache is withdrawn
// after the transition, while Range and Upsert retain management location with
// a non-routable deleting state. Physical cleanup and
// terminal object observation remain the common finalizer's responsibility.
func (o *Orchestrator) acceptSandboxDeleteLocked(ctx context.Context, sb *types.Sandbox) (bool, error) {
	if sb == nil {
		return false, nil
	}
	ctx, release, err := o.trySourceOperation(ctx, sb)
	if err != nil {
		return false, err
	}
	defer release()
	changed, err := o.st.BeginSandboxDelete(ctx, sb)
	if err != nil {
		return false, err
	}
	if !changed {
		return false, fmt.Errorf("orch: sandbox %s changed before delete acceptance", sb.ID)
	}

	deleting, err := o.st.Get(ctx, sb.ID)
	if err != nil {
		o.startSandboxDeleteFinalizer(sb.ID)
		return true, err
	}
	o.observePressureSandbox(deleting)
	o.launches.Cancel(sb.ID)
	o.clearDeadlineIntent(sb.ID)
	o.uncache(sb.ID)
	o.publishUpsert(deleting)
	o.startSandboxDeleteFinalizer(sb.ID)
	return true, nil
}

// startSandboxDeleteFinalizer coalesces repeated direct/cluster Delete calls.
// Once deleting is durable, cleanup outlives the request context and retries
// while this node process remains live. Lifecycle shutdown stops later retries
// after the bounded current attempt; the remaining deleting owner is recovered
// by ReconcileSandboxes in the next process. DrainSandboxDeletes keeps process
// dependencies open only until those accepted workers have quiesced.
func (o *Orchestrator) startSandboxDeleteFinalizer(sid string) {
	lifecycleCtx := o.launchContext()
	finish, err := o.deleteOps.Begin(lifecycleCtx)
	if err != nil {
		// Admission can be closed only during shutdown. The deleting row remains
		// the restart owner, so declining a new goroutine cannot lose cleanup.
		return
	}

	o.deleteMu.Lock()
	if o.deleteActive == nil {
		o.deleteActive = make(map[string]struct{})
	}
	if _, exists := o.deleteActive[sid]; exists {
		o.deleteMu.Unlock()
		finish()
		return
	}
	o.deleteActive[sid] = struct{}{}
	o.deleteMu.Unlock()

	go func() {
		defer finish()
		delay := launchCleanupRetryMin
		for {
			if lifecycleCtx.Err() != nil {
				o.abandonSandboxDeleteWorker(sid)
				return
			}
			if err := o.finalizeSandboxDeleteOnce(lifecycleCtx, sid); err != nil {
				o.log.Error("sandbox delete cleanup incomplete; retrying",
					"sid", sid, "retry_in", delay, "err", err)
				if !waitSandboxCleanupRetry(lifecycleCtx, delay) {
					o.abandonSandboxDeleteWorker(sid)
					return
				}
				delay = nextLaunchCleanupRetry(delay)
				continue
			}

			retired, err := o.retireSandboxDeleteWorker(sid)
			if err != nil {
				o.log.Error("sandbox delete worker retirement failed; retrying",
					"sid", sid, "retry_in", delay, "err", err)
				if !waitSandboxCleanupRetry(lifecycleCtx, delay) {
					o.abandonSandboxDeleteWorker(sid)
					return
				}
				delay = nextLaunchCleanupRetry(delay)
				continue
			}
			if retired {
				return
			}
			// A successor with the same node-local SandboxID reached deleting
			// after the previous row was hard-deleted but before this worker
			// retired. Keep the coalesced worker and finalize the new exact row.
			delay = launchCleanupRetryMin
		}
	}()
}

// retireSandboxDeleteWorker closes the same-ID successor handoff race. The
// lifecycle lock covers the final durable read and deleteActive removal: a
// later Delete either leaves a deleting row for this worker to consume or sees
// the map entry removed and starts a new worker.
func (o *Orchestrator) retireSandboxDeleteWorker(sid string) (bool, error) {
	unlock := o.lifecycle.Lock(sid)
	defer unlock()

	current, err := o.st.Get(context.Background(), sid)
	if err != nil {
		return false, err
	}
	if current != nil && current.State == types.StateDeleting {
		return false, nil
	}
	o.deleteMu.Lock()
	delete(o.deleteActive, sid)
	o.deleteMu.Unlock()
	return true, nil
}

// DrainSandboxDeletes prevents new finalizer goroutines and waits for every
// already-accepted deleting row to reach its hard-delete commit.
func (o *Orchestrator) DrainSandboxDeletes(ctx context.Context) error {
	return o.deleteOps.Drain(ctx)
}

// abandonSandboxDeleteWorker runs only after lifecycle cancellation. New
// finalizer admission is closed by that same context, so removing the process-
// local coalescing entry cannot lose a successor worker. The durable deleting
// row remains the restart owner.
func (o *Orchestrator) abandonSandboxDeleteWorker(sid string) {
	o.deleteMu.Lock()
	delete(o.deleteActive, sid)
	o.deleteMu.Unlock()
}

// startPausedCleanupRetry coalesces cleanup for a paused row whose exact
// runner, network, or RunDir owner could not yet be released and persisted, or
// whose BaseDir still needs checkpoint GC after those runtime fields are clear.
// The worker is part of acceptedOps so orderly shutdown keeps dependencies
// alive until the current attempt finishes; lifecycle cancellation stops later
// retries and leaves the durable paused owner for startup reconciliation.
// Callers invoke this while holding the sandbox lifecycle lock.
func (o *Orchestrator) startPausedCleanupRetry(sid string) {
	lifecycleCtx := o.launchContext()
	finish, err := o.acceptedOps.Begin(lifecycleCtx)
	if err != nil {
		return
	}

	o.pausedCleanupMu.Lock()
	if o.pausedCleanupActive == nil {
		o.pausedCleanupActive = make(map[string]struct{})
	}
	if _, exists := o.pausedCleanupActive[sid]; exists {
		o.pausedCleanupMu.Unlock()
		finish()
		return
	}
	o.pausedCleanupActive[sid] = struct{}{}
	o.pausedCleanupMu.Unlock()

	go func() {
		defer finish()
		delay := launchCleanupRetryMin
		for {
			if lifecycleCtx.Err() != nil {
				o.abandonPausedCleanupWorker(sid)
				return
			}
			if err := o.finalizePausedCleanupOnce(sid); err != nil {
				o.log.Error("paused sandbox ownership cleanup incomplete; retrying",
					"sid", sid, "retry_in", delay, "err", err)
				if !waitSandboxCleanupRetry(lifecycleCtx, delay) {
					o.abandonPausedCleanupWorker(sid)
					return
				}
				delay = nextLaunchCleanupRetry(delay)
				continue
			}

			retired, err := o.retirePausedCleanupWorker(sid)
			if err != nil {
				o.log.Error("paused sandbox cleanup worker retirement failed; retrying",
					"sid", sid, "retry_in", delay, "err", err)
				if !waitSandboxCleanupRetry(lifecycleCtx, delay) {
					o.abandonPausedCleanupWorker(sid)
					return
				}
				delay = nextLaunchCleanupRetry(delay)
				continue
			}
			if retired {
				return
			}
			delay = launchCleanupRetryMin
		}
	}()
}

func resultCleanupKey(sid, runID string) string { return sid + "\x00" + runID }

// startSandboxResultCleanup coalesces cleanup for an accepted exact-run result.
// The result row is durable before this is called; losing process-local
// admission leaves startup reconciliation with enough state to retry.
func (o *Orchestrator) startSandboxResultCleanup(sid, runID string) {
	o.startSandboxRunEndCheck(runID)
}

// cleanupSandboxTerminalOwnership releases the same resources for a retained
// execution result and an explicit hard delete. The caller holds both the SID
// lifecycle lock and source-operation grant through the final durable commit.
// Starting rollback and paused old-run cleanup retain their separate semantics.
func (o *Orchestrator) cleanupSandboxTerminalOwnership(ctx context.Context, sb *types.Sandbox) error {
	if err := o.validateSandboxCleanupPaths(sb); err != nil {
		return err
	}
	if sb.State != types.StateRunning && sb.State != types.StatePausing && sb.State != types.StateDeleting {
		return fmt.Errorf("orch: terminal cleanup requires running or deleting sandbox %s", sb.ID)
	}
	if sb.State == types.StateDeleting {
		if err := o.st.CheckLiveProtection(ctx, sb.ID, "", true); err != nil {
			return err
		}
		if err := o.discardRetiredMemoryForDelete(ctx, sb); err != nil {
			return err
		}
	}
	if sb.RunID != "" && sb.State != types.StateDeleting {
		if err := o.fenceSandboxRunner(ctx, sb.RunID); err != nil {
			return err
		}
	}
	if sb.VswitchPort != "" {
		var err error
		if sb.State == types.StateDeleting {
			err = o.clearDeletingSandboxNetwork(ctx, sb)
		} else {
			err = o.clearRunningSandboxNetwork(ctx, sb)
		}
		if err != nil {
			return err
		}
	}
	removeRunDir := o.removeSandboxRunDir
	if removeRunDir == nil {
		removeRunDir = os.RemoveAll
	}
	if sb.RunDir != "" {
		if err := removeRunDir(sb.RunDir); err != nil {
			return fmt.Errorf("remove sandbox RunDir %s: %w", sb.RunDir, err)
		}
	}
	if sb.State != types.StateDeleting {
		// An exited successor owns neither an old holder's RAM nor its service
		// directory. Finish this exact run's fence/network/RunDir before waiting
		// for SID history. The exact-run fence above still protects a pending
		// holder when it is itself the current run; hard delete keeps all of its
		// original generation and reader fences before removing BaseDir.
		if err := o.ensureRetiredMemoryReleased(ctx, sb.ID); err != nil {
			return err
		}
	}
	removeBaseDir := o.removeSandboxBaseDir
	if removeBaseDir == nil {
		removeBaseDir = os.RemoveAll
	}
	if sb.State == types.StateDeleting {
		state, err := o.retirementResourceState()
		if err != nil {
			return err
		}
		if state != nil {
			pending, err := state.UnsettledClients(sb.ID)
			if err != nil {
				return err
			}
			if pending {
				return api.ErrPreviousMemorySavePending
			}
		}
	}
	if sb.State == types.StateDeleting && sb.BaseDir != "" {
		if err := removeBaseDir(sb.BaseDir); err != nil {
			return fmt.Errorf("remove sandbox BaseDir %s: %w", sb.BaseDir, err)
		}
	}
	return nil
}

func (o *Orchestrator) clearRunningSandboxNetwork(ctx context.Context, sb *types.Sandbox) error {
	port := sb.VswitchPort
	o.networkAllocationMu.Lock()
	defer o.networkAllocationMu.Unlock()

	if err := o.detachPortLocked(ctx, port, sb, sb.RunID); err != nil {
		return fmt.Errorf("detach sandbox port %s: %w", port, err)
	}
	cleared, err := o.st.ClearRunningNetwork(ctx, sb)
	if err != nil {
		return err
	}
	if !cleared {
		return fmt.Errorf("orch: sandbox %s running network ownership changed before durable clear", sb.ID)
	}

	delete(o.detachedPortsPending, port)
	sb.VswitchPort, sb.FloatingIP, sb.InnerIP, sb.PortMAC = "", "", "", ""
	return nil
}

func (o *Orchestrator) finalizeSandboxResultOnce(ctx context.Context, sid, runID string) error {
	unlock := o.lifecycle.Lock(sid)
	defer unlock()

	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	sb, err := o.st.Get(cleanupCtx, sid)
	if err != nil {
		return err
	}
	if sb == nil || sb.RunID != runID || sb.ExecutionResult == nil || sb.ExecutionResult.RunID != runID {
		return nil
	}
	switch sb.State {
	case types.StateRunning, types.StatePausing:
		if sb.State == types.StatePausing {
			m, ok, err := o.st.RunPoolOwnership(cleanupCtx, sb.RunID)
			if err != nil {
				return err
			}
			if ok && m.RetirementOperationID != "" {
				o.startSandboxRunEndCheck(sb.RunID)
				return nil
			}
		}
		return o.finalizeRunningSandboxDeadLocked(cleanupCtx, sb)
	case types.StateStarting:
		if attempt, ok := o.launches.Lookup(sid); ok && attempt.RunID() == runID {
			o.launches.CancelExact(attempt)
		}
		return nil
	case types.StatePaused:
		if pausedCleanupPending(sb) {
			o.startPausedCleanupRetry(sid)
		}
		return nil
	case types.StateDeleting:
		o.startSandboxDeleteFinalizer(sid)
		return nil
	case types.StateDead:
		return nil
	default:
		return nil
	}
}

// finalizeMissingRunningSandboxOnce is startup's lost-unit path. A missing
// runner does not invent an execution result; any result accepted concurrently
// remains attached to the dead row. The observed incarnation is immutable so a
// delayed retry cannot act on a same-SID successor, including legacy rows with
// no RunID. Network fields may change as this same cleanup makes progress.
func (o *Orchestrator) finalizeMissingRunningSandboxOnce(ctx context.Context, observed *types.Sandbox) error {
	unlock := o.lifecycle.Lock(observed.ID)
	adopted := false
	defer func() {
		unlock()
		if adopted {
			o.requestDiskCheckpointRelease(observed.ID)
		}
	}()
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	sb, err := o.st.Get(cleanupCtx, observed.ID)
	if err != nil {
		return err
	}
	if sb == nil || sb.State != observed.State || sb.RunID != observed.RunID ||
		sb.InstanceID != observed.InstanceID || sb.CreatedUnix != observed.CreatedUnix || sb.APISecret != observed.APISecret ||
		sb.TemplateID != observed.TemplateID || sb.BaseDir != observed.BaseDir ||
		sb.RunDir != observed.RunDir || sb.ResumeSource != observed.ResumeSource || sb.PauseCheckpointID != observed.PauseCheckpointID {
		return nil
	}
	if sb.State == types.StateRunning && sb.ExecutionResult == nil && sb.RunID != "" && sb.DeadRunID != sb.RunID {
		if o.runSessionActive(runKindSandbox, sb.RunID) {
			o.cache(sb)
			o.observeSandboxUpsert(sb)
			adopted = true
			return nil
		}
		unit, err := o.resolveRunUnit(cleanupCtx, runKindSandbox, sb.RunID)
		if err != nil {
			return err
		}
		if unit != "" {
			active, err := o.sandboxUnitActive(cleanupCtx, unit)
			if err != nil {
				return err
			}
			if active {
				o.cache(sb)
				o.observeSandboxUpsert(sb)
				adopted = true
				return nil
			}
		}
	}
	return o.finalizeRunningSandboxDeadLocked(cleanupCtx, sb)
}

// Caller holds the SID lifecycle lock. Keep the source grant through the dead
// commit so physical source removal and its durable owner retire together.
func (o *Orchestrator) finalizeRunningSandboxDeadLocked(ctx context.Context, sb *types.Sandbox) error {
	if sb.State == types.StateRunning && sb.ExecutionResult == nil && sb.RunID != "" {
		// Reaching this path means exact-unit absence has already been confirmed.
		// Persist the known end fact separately from the unknown result so reconnect
		// snapshots cannot advertise a healthy run while cleanup is retrying.
		changed, err := o.st.MarkSandboxRunEnded(ctx, sb)
		if err != nil {
			return err
		}
		if !changed {
			return nil
		}
		sb.DeadRunID = sb.RunID
	}
	o.uncache(sb.ID)
	ended := cloneSandbox(sb)
	ended.State = types.StateDead
	o.publishUpsert(ended)
	ctx, release, err := o.trySourceOperation(ctx, sb)
	if err != nil {
		return err
	}
	defer release()
	if err := o.cleanupSandboxTerminalOwnership(ctx, sb); err != nil {
		return err
	}
	changed, err := o.st.CommitSandboxDead(ctx, sb)
	if err != nil {
		return err
	}
	if !changed {
		return fmt.Errorf("orch: sandbox %s changed before dead commit", sb.ID)
	}
	o.runs.forget(sb.RunID)
	o.releaseDetachedPortFence(sb.VswitchPort)
	o.uncache(sb.ID)
	updated, err := o.st.Get(ctx, sb.ID)
	if err != nil {
		return err
	}
	if updated != nil {
		o.publishUpsert(updated)
		o.observeSandboxUpsert(updated)
	}
	return nil
}

// A successful Pause may still have a retiring parent. Keep the first
// observation across retries, even if cleanup clears the old RunID.
type pausedRetirementWait struct {
	first *types.Sandbox
	delay time.Duration
}

// Call only for a bare errRetirementPending, after releasing lifecycle
// and source locks. The normal cleanup worker continues independently.
func (w *pausedRetirementWait) wait(ctx context.Context, sb *types.Sandbox) error {
	if w.first == nil {
		w.first, w.delay = sb, launchCleanupRetryMin
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	// Four backoffs (100, 200, 400 and 800 ms) cover a short handoff.
	if w.delay >= time.Second {
		return errors.Join(api.ErrResourceUnavailable, errRetirementPending)
	}
	if !waitSandboxCleanupRetry(ctx, w.delay) {
		return context.Cause(ctx)
	}
	w.delay = nextLaunchCleanupRetry(w.delay)
	return nil
}

func (w *pausedRetirementWait) sameInstance(sb *types.Sandbox) bool {
	first := w.first
	return sb.InstanceID == first.InstanceID && sb.CreatedUnix == first.CreatedUnix &&
		sb.BaseDir == first.BaseDir && sb.TemplateID == first.TemplateID &&
		sb.StableID() == first.StableID() && sb.State != types.StateDeleting
}

func (w *pausedRetirementWait) samePause(sb *types.Sandbox) bool {
	// A failed resume can restore the same source and clear RunID. An export
	// waiting for retirement must not consume that later paused state.
	return sb.State == types.StatePaused && sb.PressureVersion == w.first.PressureVersion &&
		sb.ResumeSource == w.first.ResumeSource &&
		(sb.RunID == "" || sb.RunID == w.first.RunID)
}

func waitSandboxCleanupRetry(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// finalizePausedCleanupOnce reloads the durable owner while holding the same
// lifecycle lock used by Delete and Resume. Successful substeps are reflected
// in cache/observation even when a later substep remains pending.
func (o *Orchestrator) finalizePausedCleanupOnce(sid string) error {
	unlock := o.lifecycle.Lock(sid)
	defer unlock()

	ctx, cancel := cleanupContext()
	defer cancel()
	sb, err := o.st.Get(ctx, sid)
	if err != nil {
		return err
	}
	if sb == nil || sb.State != types.StatePaused {
		return nil
	}
	beforeRunID, beforePort, beforeRunDir := sb.RunID, sb.VswitchPort, sb.RunDir
	err = o.cleanupPausedOwnership(ctx, sb)
	o.recordPausedCleanupProgress(sb, beforeRunID, beforePort, beforeRunDir)
	return err
}

// recordPausedCleanupProgress preserves the established route protocol:
// runner/network ownership changes are observable, while a RunDir-only clear
// is an internal durable marker that a paused route never dials.
func (o *Orchestrator) recordPausedCleanupProgress(sb *types.Sandbox, beforeRunID, beforePort, beforeRunDir string) {
	changed := sb.RunID != beforeRunID || sb.VswitchPort != beforePort || sb.RunDir != beforeRunDir
	if !changed {
		return
	}
	o.cache(sb)
	o.observePressureSandbox(sb)
	if sb.RunID != beforeRunID || sb.VswitchPort != beforePort {
		o.publishUpsert(sb)
		o.observeSandboxUpsert(sb)
	}
}

func pausedCleanupPending(sb *types.Sandbox) bool {
	return sb != nil && sb.State == types.StatePaused && (sb.RunID != "" || sb.VswitchPort != "" ||
		sb.FloatingIP != "" || sb.InnerIP != "" || sb.PortMAC != "" || sb.RunDir != "" ||
		sb.EnvdUDS != "" || sb.CiUDS != "")
}

// retirePausedCleanupWorker closes the same-ID successor handoff race under
// the lifecycle lock. A newly pending paused incarnation is consumed by the
// existing coalesced worker instead of losing its retry owner.
func (o *Orchestrator) retirePausedCleanupWorker(sid string) (bool, error) {
	unlock := o.lifecycle.Lock(sid)
	defer unlock()

	ctx, cancel := cleanupContext()
	defer cancel()
	current, err := o.st.Get(ctx, sid)
	if err != nil {
		return false, err
	}
	if pausedCleanupPending(current) {
		return false, nil
	}
	if current != nil && current.State == types.StatePaused {
		// Runtime fields are already clear. Keep only the paused BaseDir's GC
		// retry responsibility, including reader-busy and source-lock errors.
		// Select fresh refs under the same lock as retiring this SID worker.
		if _, err := o.inspectOrCleanupCheckpoint(ctx, current, false); err != nil {
			return false, err
		}
	}
	o.pausedCleanupMu.Lock()
	delete(o.pausedCleanupActive, sid)
	o.pausedCleanupMu.Unlock()
	return true, nil
}

// abandonPausedCleanupWorker runs only after lifecycle cancellation. New retry
// admission is then closed by that same context, so removing this entry cannot
// erase a successor worker. The durable paused row remains the restart owner.
func (o *Orchestrator) abandonPausedCleanupWorker(sid string) {
	o.pausedCleanupMu.Lock()
	delete(o.pausedCleanupActive, sid)
	o.pausedCleanupMu.Unlock()
}

// finalizeSandboxDeleteOnce performs one complete, ordered finalizer pass.
// Detaching a reusable connector port is durably recorded immediately; runner
// and path fields remain the compact retry record until the final hard delete.
func (o *Orchestrator) finalizeSandboxDeleteOnce(ctx context.Context, sid string) error {
	o.launches.Cancel(sid)
	if found, err := o.launches.Wait(ctx, sid); found && err != nil && ctx.Err() != nil {
		return ctx.Err()
	}

	unlock := o.lifecycle.Lock(sid)
	defer unlock()

	sb, err := o.st.Get(ctx, sid)
	if err != nil {
		return err
	}
	if sb == nil || sb.State != types.StateDeleting {
		return nil
	}
	if err := o.validateSandboxCleanupPaths(sb); err != nil {
		return err
	}

	// The accepted active generation gets the Host owner's single bounded
	// shutdown action before any runner fence. The physical cleanup timeout
	// starts afterwards and cannot truncate a larger Guest stop grace.
	stopCtx, release, err := o.trySourceOperation(context.WithoutCancel(ctx), sb)
	if err != nil {
		return err
	}
	defer release()
	if sb.DeleteShutdownRunID != "" && sb.DeleteShutdownRunID == sb.RunID && sb.ExecutionResult == nil {
		shutdown := o.shutdownSandbox
		if shutdown == nil {
			shutdown = ctl.Shutdown
		}
		if err := shutdown(stopCtx, filepath.Join(sb.RunDir, "ctl.sock"), ctl.ShutdownTarget{SandboxID: sb.ID, RunID: sb.RunID}); err != nil {
			// Lost/old owners and already retired runs still require the exact
			// unit and resource fences below. An accepted Host action retains
			// its own deadline; retrying this finalizer cannot restart grace.
			o.log.Warn("normal sandbox shutdown incomplete; fencing runner", "sid", sb.ID, "run_id", sb.RunID, "err", err)
		}
	}
	cleanupCtx, cancel := context.WithTimeout(stopCtx, 30*time.Second)
	defer cancel()
	if err := o.cleanupSandboxTerminalOwnership(cleanupCtx, sb); err != nil {
		return err
	}

	deleted, err := o.st.DeleteFinalizedSandbox(cleanupCtx, sb)
	if err != nil {
		return err
	}
	if !deleted {
		return fmt.Errorf("orch: sandbox %s deleting ownership changed before hard delete", sid)
	}
	o.runs.forget(sb.RunID)
	o.clearDeadlineIntent(sid)
	o.uncache(sid)
	o.publishDelete(sid)
	o.observeSandboxDelete(sb)
	return nil
}

// clearDeletingSandboxNetwork makes physical Detach and the durable ownership
// clear one allocation-fenced operation. Once the store CAS succeeds, later
// directory or hard-delete failures no longer need to block new allocations.
func (o *Orchestrator) clearDeletingSandboxNetwork(ctx context.Context, sb *types.Sandbox) error {
	port := sb.VswitchPort
	o.networkAllocationMu.Lock()
	defer o.networkAllocationMu.Unlock()

	if err := o.detachPortLocked(ctx, port, sb, sb.RunID); err != nil {
		return fmt.Errorf("detach sandbox port %s: %w", port, err)
	}
	cleared, err := o.st.ClearDeletingNetwork(ctx, sb)
	if err != nil {
		return err
	}
	if !cleared {
		return fmt.Errorf("orch: sandbox %s deleting network ownership changed before durable clear", sb.ID)
	}

	delete(o.detachedPortsPending, port)
	sb.VswitchPort, sb.FloatingIP, sb.InnerIP, sb.PortMAC = "", "", "", ""
	return nil
}

func (o *Orchestrator) validateSandboxCleanupPaths(sb *types.Sandbox) error {
	if sb == nil || !types.ValidLocalSandboxID(sb.ID) {
		return errors.New("orch: sandbox cleanup requires a valid sandbox identity")
	}
	if sb.VswitchPort == "" && (sb.FloatingIP != "" || sb.InnerIP != "" || sb.PortMAC != "") {
		return fmt.Errorf("orch: sandbox %s has network ownership without an exact VSwitch port", sb.ID)
	}
	if !sandboxHasLocalOwnership(sb) {
		// A fully cleaned dead history row may itself be explicitly deleted.
		return nil
	}
	wantRunDir := nodepath.SandboxRunDir(o.cfg.Paths.RunRoot, sb.ID)
	wantBaseDir := nodepath.SandboxBaseDir(o.cfg.Paths.BaseRoot, sb.ID)
	if sb.RunDir != "" && sb.RunDir != wantRunDir {
		return fmt.Errorf("orch: sandbox %s cleanup RunDir %q does not match canonical %q",
			sb.ID, sb.RunDir, wantRunDir)
	}
	if sb.BaseDir != wantBaseDir {
		return fmt.Errorf("orch: sandbox %s cleanup BaseDir %q does not match canonical %q",
			sb.ID, sb.BaseDir, wantBaseDir)
	}
	if sb.RunDir == "" && (sb.RunID != "" || sb.VswitchPort != "" || sb.FloatingIP != "" ||
		sb.InnerIP != "" || sb.PortMAC != "" || sb.EnvdUDS != "" || sb.CiUDS != "") {
		return fmt.Errorf("orch: sandbox %s has runtime ownership without a RunDir", sb.ID)
	}
	if sb.EnvdUDS != "" && sb.EnvdUDS != filepath.Join(wantRunDir, "envd.sock") {
		return fmt.Errorf("orch: sandbox %s envd UDS %q is outside canonical RunDir", sb.ID, sb.EnvdUDS)
	}
	if sb.CiUDS != "" && sb.CiUDS != filepath.Join(wantRunDir, "ci.sock") {
		return fmt.Errorf("orch: sandbox %s ci UDS %q is outside canonical RunDir", sb.ID, sb.CiUDS)
	}
	return nil
}

func sandboxHasLocalOwnership(sb *types.Sandbox) bool {
	return sb != nil && (sb.RunID != "" || sb.VswitchPort != "" || sb.FloatingIP != "" ||
		sb.InnerIP != "" || sb.PortMAC != "" || sb.RunDir != "" || sb.BaseDir != "" ||
		sb.EnvdUDS != "" || sb.CiUDS != "" || !sb.ResumeSource.Empty())
}

// fenceSandboxRunner proves the exact unit can no longer execute before any
// directory is removed. An already missing/inactive unit is an equivalent Stop
// result, but ResetFailed and the final liveness readback remain mandatory.
func (o *Orchestrator) fenceSandboxRunner(ctx context.Context, runID string) error {
	if err := o.ensureRunnerMayFence(ctx, runID); err != nil {
		return err
	}
	return o.fenceSandboxRunnerUnit(ctx, runID)
}

// Destruction callers must first own the deleting SID and its exclusive source
// grant. Unstarted capture recovery additionally holds the preparation writer
// fence and proves no capture or retained charge exists. Other callers use
// fenceSandboxRunner's pending-memory guard.
func (o *Orchestrator) fenceSandboxRunnerUnit(ctx context.Context, runID string) error {
	unit, err := o.resolveRunUnit(ctx, runKindSandbox, runID)
	if err != nil {
		return err
	}
	if unit == "" {
		// systemd may have collected the unit before trimming its delegated
		// tree. Check the configured instances for this exact retained RunID.
		return o.pruneSandboxCgroups(ctx, runID, "")
	}
	if err := o.lc.Stop(ctx, unit); err != nil {
		active, listErr := o.sandboxUnitActive(ctx, unit)
		if listErr != nil {
			return errors.Join(fmt.Errorf("stop %s: %w", unit, err), listErr)
		}
		if active {
			return fmt.Errorf("stop %s: %w", unit, err)
		}
	}
	if err := o.lc.ResetFailed(ctx, unit); err != nil {
		return fmt.Errorf("reset %s: %w", unit, err)
	}
	active, err := o.sandboxUnitActive(ctx, unit)
	if err != nil {
		return err
	}
	if active {
		return fmt.Errorf("sandbox runner unit %s remained active after stop/reset", unit)
	}
	return o.pruneSandboxCgroups(ctx, runID, unit)
}

func (o *Orchestrator) pruneSandboxCgroups(ctx context.Context, runID, unit string) error {
	pruner, ok := o.lc.(launcher.SandboxCgroupPruner)
	if !ok || runID == "" {
		return nil // launchers without delegated systemd cgroups
	}
	if unit != "" {
		return pruner.PruneSandboxCgroup(ctx, unit)
	}
	seen := make(map[string]bool)
	for _, pool := range o.poolConfigs(runKindSandbox) {
		candidate := instanceUnit(pool.Unit, runID)
		if seen[candidate] {
			continue
		}
		seen[candidate] = true
		if err := pruner.PruneSandboxCgroup(ctx, candidate); err != nil {
			return err
		}
	}
	return nil
}

func (o *Orchestrator) sandboxUnitActive(ctx context.Context, unit string) (bool, error) {
	units, err := o.lc.List(ctx, unit)
	if err != nil {
		return false, fmt.Errorf("list sandbox runner unit %s: %w", unit, err)
	}
	for _, current := range units {
		if current.Name == unit && builderUnitMayHaveProcesses(current.ActiveState) {
			return true, nil
		}
	}
	return false, nil
}

// The caller holds networkAllocationMu until it also clears any durable
// ownership. A lost RELEASE response can mean the slot is already available.
// Keep it fenced on error too, so the retry cannot detach its next owner.
func (o *Orchestrator) detachPortLocked(ctx context.Context, port string, sb *types.Sandbox, runID string) error {
	err := o.detachObservedSandboxPortLocked(ctx, port, sb, runID)
	if o.detachedPortsPending == nil {
		o.detachedPortsPending = make(map[string]struct{})
	}
	o.detachedPortsPending[port] = struct{}{}
	if errors.Is(err, vswitch.ErrPortNotAttached) {
		return nil
	}
	return err
}

func (o *Orchestrator) releaseDetachedPortFence(port string) {
	if port == "" {
		return
	}
	o.networkAllocationMu.Lock()
	delete(o.detachedPortsPending, port)
	o.networkAllocationMu.Unlock()
}
