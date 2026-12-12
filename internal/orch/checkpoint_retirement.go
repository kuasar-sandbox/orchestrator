package orch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/configsock"
	"github.com/kuasar-sandbox/orchestrator/internal/nodectl"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

var errRetirementPending = errors.New("checkpoint runtime retirement is pending")
var errCaptureOutcomePending = errors.New("checkpoint capture outcome requires reconciliation")
var errCaptureNotStarted = errors.New("checkpoint capture command was not started")

func retirementIsPending(err error) bool {
	return errors.Is(err, errRetirementPending) || errors.Is(err, errCaptureOutcomePending) || errors.Is(err, api.ErrPreviousMemorySavePending)
}

// ConfigureMemoryPressure publishes the controller before Listen restores its
// inventory. During that interval, absence in State is not release evidence.
// Keep the exact capture/owner available for the existing lifecycle retry.
func (o *Orchestrator) retirementResourceState() (*nodectl.State, error) {
	p := o.memoryPressure.Load()
	if p != nil {
		if p.state.InventoryReady() {
			return p.state, nil
		}
		return nil, fmt.Errorf("%w: resource controller inventory is not ready", errRetirementPending)
	}
	if o.cfg.ResourceListen != nil && o.cfg.ResourceListen.Enabled {
		return nil, fmt.Errorf("%w: resource controller is unavailable", errRetirementPending)
	}
	return nil, nil
}

func (o *Orchestrator) ensureRetiredMemoryReleased(ctx context.Context, sid string) error {
	if o.st == nil {
		return nil // A host without durable ownership cannot issue a permit.
	}
	rows, err := o.st.RunPoolOwnerships(ctx)
	if err != nil {
		return err
	}
	for _, m := range rows {
		if m.TaskID != sid || m.RetirementOperationID == "" {
			continue
		}
		record, err := o.recoverRunCapture(ctx, m)
		if err != nil {
			return err
		}
		if record != nil && record.Version == memorycheckpoint.ObjectCaptureVersion {
			if err := o.releaseRetiredRun(ctx, m, record); err != nil {
				return err
			}
			continue
		}
		if record == nil || !record.RAMReleased {
			if record != nil && record.Aborted {
				continue
			}
			o.startSandboxRunEndCheck(m.RunID)
			return api.ErrPreviousMemorySavePending
		}
		// The record lives under BaseDir. Finish the exact old ownership before
		// deleting that directory, otherwise a retry would lose its proof.
		if err := o.releaseRetiredRun(ctx, m, record); err != nil {
			return err
		}
	}
	return nil
}

// This exact-run check also protects indirect cleanup paths such as a failed
// launch or pool reassignment. A successor can still be stopped while an older
// run of the same SID holds frozen RAM.
func (o *Orchestrator) ensureRunnerMayFence(ctx context.Context, runID string) error {
	if runID == "" || o.st == nil {
		return nil
	}
	m, found, err := o.st.RunPoolOwnership(ctx, runID)
	if err != nil || !found || m.RetirementOperationID == "" {
		return err
	}
	record, err := o.readRunCapture(ctx, m)
	if err != nil {
		return err
	}
	if record != nil && record.Version == memorycheckpoint.ObjectCaptureVersion && record.RuntimeRetired {
		return nil
	}
	if record == nil || !record.Aborted && !record.RAMReleased {
		return api.ErrPreviousMemorySavePending
	}
	return nil
}

func (o *Orchestrator) releaseRetiredRun(ctx context.Context, m store.RunPoolOwnership, record *artifact.CaptureRecord) error {
	if record != nil && record.Version == memorycheckpoint.ObjectCaptureVersion {
		return o.releaseInstanceRun(ctx, m, record)
	}
	if record == nil || !record.RAMReleased {
		return api.ErrPreviousMemorySavePending
	}
	if _, err := o.retirementResourceState(); err != nil {
		return err
	}
	if err := o.fenceSandboxRunner(ctx, m.RunID); err != nil {
		return err
	}
	if !m.ParentRetired {
		if _, err := o.mutateRetirement(ctx, m.RunID, func(current *store.RunPoolOwnership) error {
			if current.RetirementOperationID != m.RetirementOperationID {
				return errors.New("retired owner changed during release")
			}
			current.ParentRetired = true
			return nil
		}); err != nil {
			return err
		}
	}
	if err := memorycheckpoint.RemoveHolderDirectory(*record); err != nil {
		// RAM and its resource charge are already gone, and the exact old
		// unit is fenced. Keep only this directory cleanup responsibility;
		// it cannot block controller startup or re-create a RAM obligation.
		return errors.Join(errRetirementPending, err)
	}
	return o.runs.forget(m.RunID)
}

func (o *Orchestrator) discardRetiredMemoryForDelete(ctx context.Context, sb *types.Sandbox) error {
	if _, err := o.retirementResourceState(); err != nil {
		return err
	}
	g := sourceGrant(ctx)
	if sb.State != types.StateDeleting || g == nil || g.sid != sb.ID || g.instanceID != sb.InstanceID || g.baseDir != sb.BaseDir {
		return errors.New("discarding holder tasks requires deleting source ownership")
	}
	rows, err := o.st.RunPoolOwnerships(ctx)
	if err != nil {
		return err
	}
	var retiring []store.RunPoolOwnership
	directories := map[string]bool{filepath.Join(sb.BaseDir, "checkpoint"): true}
	for _, m := range rows {
		if m.TaskID == sb.ID && m.RetirementOperationID != "" {
			retiring = append(retiring, m)
			directories[filepath.Join(m.RetirementBaseDir, "checkpoint")] = true
		}
	}
	// Wait for an in-progress local publication before fencing execution. The
	// external source grant prevents new host source operations. Release the
	// global fence before waiting for units, content I/O or per-object readers.
	var existing []string
	for dir := range directories {
		if _, err := os.Stat(dir); err == nil {
			existing = append(existing, dir)
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if len(existing) > 0 {
		fence, err := artifact.LockCheckpointSources(ctx, existing...)
		if err != nil {
			return err
		}
		for _, dir := range existing {
			records, readErr := memorycheckpoint.ListRecords(dir)
			if readErr != nil {
				fence.Close()
				return readErr
			}
			for _, record := range records {
				if err := memorycheckpoint.RequireLegacyDrained(record); err != nil {
					fence.Close()
					return err
				}
			}
		}
		if err := fence.Close(); err != nil {
			return err
		}
	}
	fenced := map[string]bool{}
	if sb.RunID != "" {
		if err := o.fenceSandboxRunnerUnit(ctx, sb.RunID); err != nil {
			return err
		}
		fenced[sb.RunID] = true
	}
	for _, m := range retiring {
		if !fenced[m.RunID] {
			if err := o.fenceSandboxRunnerUnit(ctx, m.RunID); err != nil {
				return err
			}
			fenced[m.RunID] = true
		}
	}
	// The external source grant has withdrawn all durable roots. Per-object
	// reader guards still protect open views; a live reader defers hard deletion.
	access, err := artifact.NewProcessStorage(nil)
	if err != nil {
		return err
	}
	defer access.Close()
	for dir := range directories {
		if _, err = os.Stat(dir); errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return err
		}
		// Unified tasks retain per-object reader protection. Cancel the
		// unreferenced leaves first: a Holder may itself pin a completed
		// parent in this directory until its save has joined.
		if err = access.CleanupHolderTasks(ctx, artifact.Checkpoint{Directory: dir, SandboxID: sb.ID, Retain: []artifact.CheckpointSource{}}); err != nil {
			return errors.Join(errRetirementPending, err)
		}
		legacyGuard, guardErr := memorycheckpoint.ExclusiveDirectory(dir)
		if guardErr != nil {
			return errors.Join(errRetirementPending, guardErr)
		}
		// Legacy readers still exclude physical directory removal.
		defer legacyGuard.Close()
	}
	for _, m := range retiring {
		record, err := o.readRunCapture(ctx, m)
		if err != nil {
			return err
		}
		if record == nil {
			if err = o.discardAbsentCapture(ctx, m); err != nil {
				return err
			}
			continue
		}
		if record.Version == memorycheckpoint.ObjectCaptureVersion {
			// Terminal fencing, unlike fast Pause, has positively ended execution.
			if err = o.releaseInstanceRunWhenReady(ctx, m, record, true); err != nil {
				return err
			}
		} else if err = o.releaseRetiredRun(ctx, m, record); err != nil {
			return err
		}
	}
	return nil
}

func (o *Orchestrator) discardAbsentCapture(ctx context.Context, m store.RunPoolOwnership) error {
	if _, err := o.retirementResourceState(); err != nil {
		return err
	}
	// The caller holds the directory guard for every existing source directory.
	// Reacquiring the same OFD exclusion would conflict with our own guard.
	// All exact units are fenced and no new reader can attach under the source
	// grant. Recheck absence after taking the reader fence, then require the
	// resource controller to confirm there is no prepared/holding receipt.
	record, err := o.readRunCapture(ctx, m)
	if err != nil {
		return err
	}
	if record != nil {
		return errCaptureOutcomePending
	}
	return o.runs.forget(m.RunID)
}

func retirementCommandEnvironment(permit *ctl.HostRetirementPermit) ([]string, error) {
	const prefix = "SANDBOX_CHECKPOINT_RETIREMENT="
	env := make([]string, 0, len(os.Environ())+1)
	for _, value := range os.Environ() {
		if !strings.HasPrefix(value, prefix) {
			env = append(env, value)
		}
	}
	if permit != nil {
		raw, err := json.Marshal(permit)
		if err != nil {
			return nil, err
		}
		env = append(env, prefix+string(raw))
	}
	return env, nil
}

func runRetirementEvent(m store.RunPoolOwnership) configsock.RunRetirementEvent {
	return configsock.RunRetirementEvent{OperationID: m.RetirementOperationID, SandboxID: m.TaskID,
		InstanceID: m.RetirementInstanceID, RunID: m.RunID, CheckpointID: m.RetirementCheckpointID,
		MemoryID: m.MemoryID, Epoch: m.MemoryEpoch, GroupID: m.GroupID}
}

func (o *Orchestrator) readRunCapture(ctx context.Context, m store.RunPoolOwnership) (*artifact.CaptureRecord, error) {
	if m.RetirementOperationID == "" || m.RetirementCheckpointID == "" || m.RetirementBaseDir == "" {
		return nil, nil
	}
	run := artifact.CurrentRun{SandboxID: m.TaskID, InstanceID: m.RetirementInstanceID, RunID: m.RunID}
	var attempt []string
	if m.GroupID != "" {
		attempt = []string{m.GroupID}
	} else if m.MemoryID != "" {
		attempt = []string{m.MemoryID}
	}
	record, err := artifact.ReadCheckpointCapture(ctx, filepath.Join(m.RetirementBaseDir, "checkpoint"), run, m.RetirementCheckpointID, attempt...)
	if errors.Is(err, diffstore.ErrEncryptionRequired) {
		keylessErr := err
		record, err = o.readConfiguredCapture(ctx, m, attempt)
		if err != nil {
			err = errors.Join(keylessErr, err)
		}
	}
	if err != nil {
		return nil, errors.Join(errCaptureOutcomePending, err)
	}
	if record == nil {
		return nil, nil
	}
	if record.HostOperationID != m.RetirementOperationID {
		return nil, errors.Join(errCaptureOutcomePending, errors.New("capture host operation identity mismatch"))
	}
	if m.GroupID != "" && record.GroupID != m.GroupID {
		return nil, errors.Join(errCaptureOutcomePending, errors.New("capture group changed"))
	}
	if m.MemoryID != "" && (record.MemoryID != m.MemoryID || record.Epoch != m.MemoryEpoch) {
		return nil, errors.Join(errCaptureOutcomePending, errors.New("capture memory generation changed"))
	}
	return record, nil
}

// Content records describe availability and execution retirement. Physical
// resource release comes only from the exact CID account. Legacy records must
// already have been drained by the previous implementation.
func (o *Orchestrator) recoverRunCapture(ctx context.Context, m store.RunPoolOwnership) (*artifact.CaptureRecord, error) {
	record, err := o.readRunCapture(ctx, m)
	if err == nil && record != nil && record.Version == memorycheckpoint.ObjectCaptureVersion {
		return o.recoverInstanceExecution(ctx, m, record)
	}
	if err != nil || record == nil || record.Committed && !record.RuntimeRetired || record.RAMReleased || record.Aborted || record.Discarded {
		return record, err
	}
	path, err := memorycheckpoint.RecordPath(filepath.Join(m.RetirementBaseDir, "checkpoint"), m.RetirementCheckpointID, record.MemoryID)
	if err != nil {
		return nil, err
	}
	recovered, err := memorycheckpoint.RecoverMemoryRelease(ctx, path, *record)
	if err != nil {
		return nil, err
	}
	record = &recovered.Record
	if recovered.ProducerExited && !record.Aborted && !record.FileReady && !record.RAMReleased {
		// Existing readers can still own frozen RAM. Keep the physical obligation
		// retryable without advertising this source as a successful new capture.
		return record, errors.Join(api.ErrPreviousMemorySavePending,
			fmt.Errorf("%w: checkpoint %s memory %s", memorycheckpoint.ErrMemoryUnavailable, record.CheckpointID, record.MemoryID))
	}
	return record, nil
}

// mutateRetirement serializes with full run retirement and reads the latest
// durable row before updating it. In particular a delayed prepare/commit never
// overwrites a parent's already-persisted ACK.
func (o *Orchestrator) mutateRetirement(ctx context.Context, runID string, mutate func(*store.RunPoolOwnership) error) (store.RunPoolOwnership, error) {
	o.runs.retireMu.Lock()
	defer o.runs.retireMu.Unlock()
	m, found, err := o.st.RunPoolOwnership(ctx, runID)
	if err != nil {
		return m, err
	}
	if !found {
		return m, fmt.Errorf("run %s has no durable owner", runID)
	}
	if err := mutate(&m); err != nil {
		return m, err
	}
	if err := o.st.SaveRunPoolOwnership(ctx, m); err != nil {
		return m, err
	}
	o.runs.mu.Lock()
	if o.runs.metadata == nil {
		o.runs.metadata = map[string]store.RunPoolOwnership{}
	}
	o.runs.metadata[runID] = m
	o.runs.mu.Unlock()
	return m, nil
}

func (o *Orchestrator) prepareCheckpointRetirement(ctx context.Context, sb *types.Sandbox, checkpointID string, group ...bool) (*ctl.HostRetirementPermit, error) {
	if plan := captureAdmissionFor(ctx, sb); plan != nil && plan.checked && plan.retentionSupported != nil && !*plan.retentionSupported {
		return nil, nil
	}
	if sb == nil || sb.InstanceID == "" || sb.RunID == "" || checkpointID == "" {
		return nil, nil
	}
	o.runSessionsMu.Lock()
	session := o.runSessions[runSessionKey{kind: runKindSandbox, runID: sb.RunID}]
	known, supported := session != nil, session != nil && session.holderRetirement
	groupUnsupported := len(group) > 0 && group[0] && session != nil && !session.groupRetirement
	o.runSessionsMu.Unlock()
	if groupUnsupported {
		return nil, errors.New("runner lacks whole-checkpoint retirement capability")
	}
	if !known {
		if o.allowLegacyAssignmentWithoutRunSession {
			return nil, nil
		}
		return nil, errRetirementPending
	}
	if !supported {
		return nil, nil
	}
	// Establish the stable checkpoint directory before the host intent. Even a
	// crash before command dispatch can then take its reader lock during delete.
	if err := os.MkdirAll(filepath.Join(sb.BaseDir, "checkpoint"), 0700); err != nil {
		return nil, err
	}
	permit := ctl.HostRetirementPermit{Version: 1, SandboxID: sb.ID, InstanceID: sb.InstanceID, RunID: sb.RunID, CheckpointID: checkpointID, OperationID: checkpointID, DeferVMMExit: true}
	_, err := o.mutateRetirement(ctx, sb.RunID, func(m *store.RunPoolOwnership) error {
		if m.Kind != runKindSandbox || (m.TaskID != "" && m.TaskID != sb.ID) {
			return errors.New("runner retirement owner mismatch")
		}
		if m.RetirementOperationID != "" && m.RetirementOperationID != permit.OperationID {
			return errRetirementPending
		}
		m.TaskID = sb.ID
		m.RetirementOperationID, m.RetirementCheckpointID = permit.OperationID, checkpointID
		m.RetirementInstanceID, m.RetirementBaseDir = sb.InstanceID, sb.BaseDir
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &permit, nil
}

func (o *Orchestrator) abortCheckpointRetirement(ctx context.Context, sb *types.Sandbox, permit ctl.HostRetirementPermit) error {
	if _, err := o.retirementResourceState(); err != nil {
		return err
	}
	_, err := o.mutateRetirement(ctx, sb.RunID, func(m *store.RunPoolOwnership) error {
		if m.TaskID != sb.ID || m.RetirementOperationID != permit.OperationID || m.Role != "" {
			return errors.New("cannot abort committed runner retirement")
		}
		m.RetirementOperationID, m.RetirementCheckpointID, m.RetirementInstanceID = "", "", ""
		m.RetirementBaseDir = ""
		m.MemoryID, m.MemoryEpoch, m.RetainCheckpoint, m.ParentRetired = "", 0, false, false
		m.GroupID = ""
		return nil
	})
	return err
}

func captureSource(record *artifact.CaptureRecord) (types.ResumeSource, error) {
	if record != nil && record.Lost() {
		return types.ResumeSource{}, fmt.Errorf("%w: checkpoint %s memory %s", memorycheckpoint.ErrMemoryLost, record.CheckpointID, record.MemoryID)
	}
	if record == nil || !record.Committed || !record.RuntimeRetired || record.Discarded {
		return types.ResumeSource{}, errCaptureOutcomePending
	}
	source := types.ResumeSource{Kind: types.ResumeSourceSnapshot, Ref: record.SnapshotRef, SandboxRef: record.SandboxRef}
	if record.GroupID != "" && record.MemoryID == "" {
		source = types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: record.SandboxRef}
	}
	if !source.Valid() {
		return types.ResumeSource{}, errors.Join(errCaptureOutcomePending, errors.New("committed capture has invalid source"))
	}
	return source, nil
}

// A committed capture overrides a lost CLI response. An aborted or absent
// capture, including CLI exit 79, says nothing about the health of the guest.
func (o *Orchestrator) recoverCaptureOutcome(ctx context.Context, sb *types.Sandbox, permit *ctl.HostRetirementPermit, source types.ResumeSource, captureErr error) (types.ResumeSource, error) {
	safe := func() bool {
		if captureErr == nil || errors.Is(captureErr, errCaptureNotStarted) {
			return true
		}
		outcome, err := o.pauseRuntime(ctx, sb)
		return err == nil && safePauseOutcome(outcome)
	}
	if permit == nil {
		if sb.PauseCheckpointID != "" && !safe() {
			return types.ResumeSource{}, errors.Join(errCaptureOutcomePending, captureErr)
		}
		return source, captureErr
	}
	m, found, err := o.st.RunPoolOwnership(ctx, sb.RunID)
	if err != nil || !found {
		return types.ResumeSource{}, errors.Join(errCaptureOutcomePending, captureErr, err)
	}
	if sb.PauseCheckpointID != "" && (m.TaskID != sb.ID || m.RetirementInstanceID != sb.InstanceID || m.RetirementOperationID != permit.OperationID || m.RetirementCheckpointID != sb.PauseCheckpointID) {
		return types.ResumeSource{}, errors.Join(errCaptureOutcomePending, captureErr)
	}
	record, err := o.recoverRunCapture(ctx, m)
	if err != nil {
		return types.ResumeSource{}, errors.Join(errCaptureOutcomePending, captureErr, err)
	}
	if record != nil && record.Committed {
		if !record.RuntimeRetired {
			record, err = o.awaitCapturedRuntime(ctx, m, record)
			if err != nil {
				return types.ResumeSource{}, errors.Join(errCaptureOutcomePending, captureErr, err)
			}
			record, err = o.recoverRunCapture(ctx, m)
			if err != nil {
				return types.ResumeSource{}, errors.Join(errCaptureOutcomePending, captureErr, err)
			}
		}
		fixed, err := captureSource(record)
		if err != nil {
			return types.ResumeSource{}, errors.Join(errCaptureOutcomePending, captureErr, err)
		}
		if captureErr == nil && source != fixed {
			return types.ResumeSource{}, errors.Join(errCaptureOutcomePending, errors.New("capture response differs from committed source"))
		}
		return fixed, nil
	}
	if (record == nil || record.Aborted) && safe() {
		if err := o.abortCheckpointRetirement(ctx, sb, *permit); err != nil {
			return types.ResumeSource{}, errors.Join(errCaptureOutcomePending, captureErr, err)
		}
		return source, captureErr
	}
	return types.ResumeSource{}, errors.Join(errCaptureOutcomePending, captureErr)
}

func (o *Orchestrator) awaitCapturedRuntime(ctx context.Context, m store.RunPoolOwnership, record *artifact.CaptureRecord) (*artifact.CaptureRecord, error) {
	// Same bounded cleanup budget as paused ownership. The durable producer
	// record and existing retry worker retain responsibility after this waiter.
	waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for record != nil && record.Committed && !record.RuntimeRetired {
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-timer.C:
		case <-waitCtx.Done():
			timer.Stop()
			return nil, waitCtx.Err()
		}
		var err error
		record, err = o.readRunCapture(waitCtx, m)
		if err != nil {
			return nil, err
		}
	}
	if record == nil || !record.Committed || !record.RuntimeRetired {
		return nil, errCaptureOutcomePending
	}
	return record, nil
}

func applyCaptureHolderOwnership(m *store.RunPoolOwnership, record *artifact.CaptureRecord) {
	m.Role, m.MemoryID, m.MemoryEpoch, m.GroupID = store.RunRoleMemoryHolder, record.MemoryID, record.Epoch, record.GroupID
	if m.GroupID != "" {
		m.Role = store.RunRoleCheckpointHolder
	}
}

func (o *Orchestrator) capturedHolderOwnership(ctx context.Context, sb *types.Sandbox) (*store.RunPoolOwnership, error) {
	m, found, err := o.st.RunPoolOwnership(ctx, sb.RunID)
	if err != nil || !found || m.RetirementOperationID == "" {
		return nil, err
	}
	record, err := o.recoverRunCapture(ctx, m)
	if err != nil {
		return nil, err
	}
	if _, err := captureSource(record); err != nil {
		return nil, err
	}
	applyCaptureHolderOwnership(&m, record)
	return &m, nil
}

func (o *Orchestrator) commitPausedCapture(ctx context.Context, sb *types.Sandbox, source types.ResumeSource, checkpointID string) (bool, error) {
	o.runs.retireMu.Lock()
	defer o.runs.retireMu.Unlock()
	holder, err := o.capturedHolderOwnership(ctx, sb)
	if err != nil {
		return false, err
	}
	changed, err := o.st.CommitPauseAttempt(ctx, sb.ID, sb.RunID, sb.PauseCheckpointID, source, checkpointID, holder)
	if err != nil || !changed || holder == nil {
		return changed, err
	}
	o.runs.mu.Lock()
	if o.runs.metadata == nil {
		o.runs.metadata = map[string]store.RunPoolOwnership{}
	}
	o.runs.metadata[sb.RunID] = *holder
	o.runs.mu.Unlock()
	return true, nil
}

// RunRetirementRole is called by the authenticated parent. It deliberately
// takes neither SID nor source locks: capture owns them while waiting for ACK.
func (o *Orchestrator) RunRetirementRole(ctx context.Context, kind, runID string, ack *configsock.RunRetirementEvent) (configsock.RunRoleResponse, error) {
	if kind != runKindSandbox {
		return configsock.RunRoleResponse{}, errors.New("only sandbox runners may retire as holders")
	}
	m, found, err := o.st.RunPoolOwnership(ctx, runID)
	if err != nil {
		return configsock.RunRoleResponse{}, err
	}
	if !found || m.RetirementOperationID == "" {
		if ack != nil {
			return configsock.RunRoleResponse{}, errors.New("unknown retirement event")
		}
		return configsock.RunRoleResponse{}, nil
	}
	out := configsock.RunRoleResponse{Pending: true}
	if m.IsCaptureHolder() {
		event := runRetirementEvent(m)
		out.Retirement, out.Acknowledged = &event, m.ParentRetired
	}
	if ack == nil {
		return out, nil
	}
	if out.Retirement == nil || *out.Retirement != *ack {
		return out, errors.New("runner retirement acknowledgement changed")
	}
	firstAck := false
	m, err = o.mutateRetirement(ctx, runID, func(current *store.RunPoolOwnership) error {
		if !current.IsCaptureHolder() || runRetirementEvent(*current) != *ack {
			return errors.New("runner retirement identity changed")
		}
		firstAck = !current.ParentRetired
		current.ParentRetired = true
		return nil
	})
	if err != nil {
		return out, err
	}
	if firstAck {
		o.log.Info("checkpoint parent retirement acknowledged", "sid", ack.SandboxID,
			"run_id", runID, "memory_id", ack.MemoryID, "epoch", ack.Epoch)
	}
	o.runSessionsMu.Lock()
	if o.retirementWake != nil {
		close(o.retirementWake)
	}
	o.retirementWake = make(chan struct{})
	o.runSessionsMu.Unlock()
	o.startSandboxRunEndCheck(runID)
	if err := o.retireHolderExecution(m); err != nil {
		return out, err
	}
	out.Acknowledged = true
	return out, nil
}

// The frozen holder retains its durable unit identity and source-pool memory
// charge, but no longer owns an execution placement. RetireExecution matches
// the exact old run, so replay cannot remove a successor's placement or budget.
// A prepared resource receipt still protects B until CommitRetained converts
// it to R; keep paused cleanup pending if that commit has not completed yet.
func (o *Orchestrator) retireHolderExecution(m store.RunPoolOwnership) error {
	if !m.IsCaptureHolder() || !m.ParentRetired || m.TaskID == "" || m.RunID == "" {
		return errRetirementPending
	}
	record, err := o.readRunCapture(context.Background(), m)
	if err != nil {
		return err
	}
	if record == nil || !record.RuntimeRetired {
		return errRetirementPending
	}
	state, err := o.retirementResourceState()
	if err != nil {
		return err
	}
	if record.Version == memorycheckpoint.ObjectCaptureVersion && record.RuntimeClientID != "" {
		if state == nil {
			return errRetirementPending
		}
		account, found, err := state.ClientAccount(m.TaskID, record.RuntimeClientID)
		if err != nil {
			return err
		}
		if !found || (account.Phase != resource.PhaseRetiring && account.Phase != resource.PhaseReleased) {
			return errRetirementPending
		}
	}
	if state != nil {
		if err := state.RetireExecution(m.TaskID, m.RunID); err != nil {
			return errors.Join(errRetirementPending, err)
		}
	}
	o.runs.releaseRuntimeSlot(m.RunID)
	return nil
}

func (o *Orchestrator) awaitParentRetirement(ctx context.Context, m store.RunPoolOwnership) error {
	for {
		o.runSessionsMu.Lock()
		if o.retirementWake == nil {
			o.retirementWake = make(chan struct{})
		}
		wake := o.retirementWake
		session := o.runSessions[runSessionKey{kind: runKindSandbox, runID: m.RunID}]
		if session != nil && session.holderRetirement {
			select {
			case session.retirements <- runRetirementEvent(m):
			default:
			}
		}
		o.runSessionsMu.Unlock()
		current, found, err := o.st.RunPoolOwnership(ctx, m.RunID)
		if err != nil {
			return err
		}
		if !found || runRetirementEvent(current) != runRetirementEvent(m) {
			return errors.New("runner retirement owner changed")
		}
		if current.ParentRetired {
			return o.retireHolderExecution(current)
		}
		if session == nil || !session.holderRetirement {
			return errRetirementPending
		}
		select {
		case <-wake:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (o *Orchestrator) commitCheckpointRetirement(ctx context.Context, sb *types.Sandbox, permit ctl.HostRetirementPermit, capture artifact.CaptureRecord) error {
	if !capture.Committed || !capture.RuntimeRetired || capture.HostOperationID != permit.OperationID || capture.CheckpointID != permit.CheckpointID || capture.Producer.SandboxID != sb.ID || capture.Producer.InstanceID != sb.InstanceID || capture.Producer.RunID != sb.RunID {
		return errCaptureOutcomePending
	}
	m, found, err := o.st.RunPoolOwnership(ctx, sb.RunID)
	if err != nil {
		return err
	}
	if !found || !m.IsCaptureHolder() || m.GroupID != capture.GroupID || m.MemoryID != capture.MemoryID || m.MemoryEpoch != capture.Epoch {
		return errors.New("missing committed holder role")
	}
	return o.awaitParentRetirement(ctx, m)
}

func (o *Orchestrator) cleanupRetiredRunner(ctx context.Context, sb *types.Sandbox) (bool, error) {
	m, found, err := o.st.RunPoolOwnership(ctx, sb.RunID)
	if err != nil {
		return false, err
	}
	if !found || m.RetirementOperationID == "" {
		return false, nil
	}
	record, err := o.readRunCapture(ctx, m)
	if err != nil {
		return true, err
	}
	if record == nil || !record.Committed || !record.RuntimeRetired || !m.IsCaptureHolder() {
		return true, errCaptureOutcomePending
	}
	permit := ctl.HostRetirementPermit{Version: 1, SandboxID: sb.ID, InstanceID: sb.InstanceID, RunID: sb.RunID, CheckpointID: m.RetirementCheckpointID, OperationID: m.RetirementOperationID}
	if err := o.commitCheckpointRetirement(ctx, sb, permit, *record); err != nil {
		return true, err
	}
	o.startSandboxRunEndCheck(sb.RunID)
	return true, nil
}

// Uses the existing bounded run-end worker/retry queue. Holder disconnection is
// never interpreted as ordinary runtime failure or physical memory release.
func (o *Orchestrator) reconcileRetiredRun(ctx context.Context, observed store.RunPoolOwnership) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	current, found, err := o.st.RunPoolOwnership(ctx, observed.RunID)
	if err != nil || !found {
		return err
	}
	if current.RetirementOperationID == "" {
		return nil
	}
	record, err := o.recoverRunCapture(ctx, current)
	if err != nil {
		return err
	}
	if record == nil {
		return o.reconcileUnstartedCapture(ctx, current)
	}
	sandbox, err := o.st.Get(ctx, current.TaskID)
	if err != nil {
		return err
	}
	if record.Aborted {
		unlock := o.lifecycle.Lock(current.TaskID)
		defer unlock()
		// A killed preparation cannot perform the SDK's ordinary private
		// directory cleanup. Keep its exact owner until this cleanup succeeds;
		// never follow or remove the successor's canonical RunDir.
		if err := memorycheckpoint.RemoveHolderDirectory(*record); err != nil {
			return errors.Join(errRetirementPending, err)
		}
		sb, err := o.st.Get(ctx, current.TaskID)
		if err != nil {
			return err
		}
		permit := ctl.HostRetirementPermit{OperationID: current.RetirementOperationID, CheckpointID: current.RetirementCheckpointID}
		if sb != nil && sb.InstanceID == current.RetirementInstanceID && sb.RunID == current.RunID && sb.State == types.StatePausing {
			if sb.PauseCheckpointID != "" && sb.PauseCheckpointID != current.RetirementCheckpointID {
				return errCaptureOutcomePending
			}
			return o.reconcilePauseLocked(ctx, sb, &permit)
		}
		producer := &types.Sandbox{ID: current.TaskID, RunID: current.RunID, InstanceID: current.RetirementInstanceID}
		if err := o.abortCheckpointRetirement(ctx, producer, permit); err != nil {
			return err
		}
		// Recheck the ordinary runner after dropping its retirement intent. It
		// may have exited while its parent waited for the unknown capture role.
		return errRetirementPending
	}
	if record.Committed && !record.RuntimeRetired {
		return errCaptureOutcomePending
	}

	if sandbox != nil && sandbox.State == types.StatePausing && sandbox.RunID == current.RunID && sandbox.InstanceID == current.RetirementInstanceID {
		unlock := o.lifecycle.Lock(current.TaskID)
		defer unlock()
		sb, err := o.st.Get(ctx, current.TaskID)
		if err != nil {
			return err
		}
		if sb == nil || sb.InstanceID != current.RetirementInstanceID || sb.RunID != current.RunID || sb.State != types.StatePausing || (sb.PauseCheckpointID != "" && sb.PauseCheckpointID != current.RetirementCheckpointID) {
			return errCaptureOutcomePending
		}
		if record.Lost() {
			// Retirement is irreversible. Keep the last usable historical source
			// and finish this exact run as dead, never as an unusable paused S.
			o.log.Warn("checkpoint memory lost after runtime retirement", "sid", sb.ID,
				"run_id", current.RunID, "memory_id", record.MemoryID, "epoch", record.Epoch)
			return o.finalizeRunningSandboxDeadLocked(ctx, sb)
		}
		source, err := captureSource(record)
		if err != nil {
			return err
		}
		checkpointID := ""
		if current.RetainCheckpoint {
			checkpointID = current.RetirementCheckpointID
		}
		changed, err := o.commitPausedCapture(ctx, sb, source, checkpointID)
		if err != nil {
			return err
		}
		if !changed {
			return errCaptureOutcomePending
		}
		paused, err := o.st.Get(ctx, sb.ID)
		if err != nil {
			return err
		}
		o.cache(paused)
		o.publishUpsert(paused)
		o.observeSandboxUpsert(paused)
		o.startPausedCleanupRetry(sb.ID)
		return errRetirementPending
	}
	if !current.IsCaptureHolder() {
		if !record.Lost() {
			if _, err := captureSource(record); err != nil {
				return err
			}
		}
		// A delete may have superseded the unknown pause outcome. Preserve the
		// committed holder identity without resurrecting the deleting sandbox.
		current, err = o.mutateRetirement(ctx, current.RunID, func(m *store.RunPoolOwnership) error {
			if m.RetirementOperationID != record.HostOperationID {
				return errors.New("capture operation changed during recovery")
			}
			applyCaptureHolderOwnership(m, record)
			return nil
		})
		if err != nil {
			return err
		}
	}
	if current.ParentRetired {
		if err := o.retireHolderExecution(current); err != nil {
			return err
		}
	}
	if err := o.releaseRetiredRun(ctx, current, record); err != nil {
		return err
	}
	// A fast Pause cannot collect while its holder pins the directory. The
	// existing run-end worker gets a real collection opportunity once RAM and
	// the holder are gone, even when ordinary RunDir ownership is already clear.
	o.cleanupCheckpointAfterMemorySave(ctx, current)
	return nil
}

// Completion ends predecessor protection. Refresh the current instance through
// its existing online or paused cleanup worker, which selects fresh references.
func (o *Orchestrator) cleanupCheckpointAfterMemorySave(_ context.Context, retired store.RunPoolOwnership) {
	unlock := o.lifecycle.Lock(retired.TaskID)
	defer unlock()
	ctx, cancel := cleanupContext()
	defer cancel()
	current, err := o.st.Get(ctx, retired.TaskID)
	if err != nil {
		o.log.Warn("checkpoint completion cleanup lookup failed", "sid", retired.TaskID, "err", err)
		return
	}
	if current == nil || current.InstanceID != retired.RetirementInstanceID || current.BaseDir != retired.RetirementBaseDir {
		return
	}
	if current.State == types.StateRunning && current.RunID != retired.RunID {
		o.requestDiskCheckpointRelease(retired.TaskID)
	} else if current.State == types.StatePaused {
		o.startPausedCleanupRetry(retired.TaskID)
	}
}

// An intent can survive a conductor crash before the capture command reaches
// PrepareHolder. Absence alone is not a release fact: fence preparation and
// the exact producer while holding the SID/source authority, then recheck.
func (o *Orchestrator) reconcileUnstartedCapture(ctx context.Context, observed store.RunPoolOwnership) error {
	unlock := o.lifecycle.Lock(observed.TaskID)
	defer unlock()
	current, found, err := o.st.RunPoolOwnership(ctx, observed.RunID)
	if err != nil {
		return err
	}
	if !found || current.RetirementOperationID == "" {
		return nil
	}
	if !sameUnstartedCapture(current, observed) {
		return errCaptureOutcomePending
	}
	sb, err := o.st.Get(ctx, current.TaskID)
	if err != nil {
		return err
	}
	if sb == nil || sb.State != types.StatePausing || sb.RunID != current.RunID ||
		sb.InstanceID != current.RetirementInstanceID || sb.BaseDir != current.RetirementBaseDir || (sb.PauseCheckpointID != "" && sb.PauseCheckpointID != current.RetirementCheckpointID) {
		return errCaptureOutcomePending
	}
	ctx, release, err := o.trySourceOperation(ctx, sb)
	if err != nil {
		return errors.Join(errRetirementPending, err)
	}
	defer release()
	preparation, err := memorycheckpoint.LockPreparation(filepath.Join(current.RetirementBaseDir, "checkpoint"), current.RetirementCheckpointID)
	if err != nil {
		return errors.Join(errCaptureOutcomePending, err)
	}
	defer preparation.Close()
	checkAbsent := func() error {
		record, err := o.readRunCapture(ctx, current)
		if err != nil {
			return err
		}
		if record != nil {
			return errCaptureOutcomePending
		}
		if _, err := o.retirementResourceState(); err != nil {
			return err
		}
		return nil
	}
	if err := checkAbsent(); err != nil {
		return err
	}
	safe, terminal, err := o.pauseRecoveryDecision(ctx, sb)
	if err != nil {
		return err
	}
	// A parent may be waiting for its retirement role before reporting exit.
	// With definitive termination, detach the uncommitted intent first.
	if !safe {
		if err := o.markPauseTerminal(ctx, sb); err != nil {
			return err
		}
	}
	if safe || terminal {
		if err := checkAbsent(); err != nil {
			return err
		}
		permit := ctl.HostRetirementPermit{OperationID: current.RetirementOperationID, CheckpointID: current.RetirementCheckpointID}
		if err := o.abortCheckpointRetirement(ctx, sb, permit); err != nil {
			return err
		}
		if safe {
			return o.rollbackPause(ctx, sb)
		}
		return o.finalizeRunningSandboxDeadLocked(ctx, sb)
	}
	// The preparation lock excludes a delayed holder transition. This is the
	// only non-delete path allowed to fence an intent without a capture fact.
	if err := o.fenceSandboxRunnerUnit(ctx, current.RunID); err != nil {
		return errors.Join(errRetirementPending, err)
	}
	latest, found, err := o.st.RunPoolOwnership(ctx, current.RunID)
	if err != nil {
		return err
	}
	if !found || !sameUnstartedCapture(latest, current) {
		return errCaptureOutcomePending
	}
	if err := checkAbsent(); err != nil {
		return err
	}
	if err := o.abortCheckpointRetirement(ctx, sb, ctl.HostRetirementPermit{OperationID: current.RetirementOperationID, CheckpointID: current.RetirementCheckpointID}); err != nil {
		return err
	}
	return o.finalizeRunningSandboxDeadLocked(ctx, sb)
}

func sameUnstartedCapture(a, b store.RunPoolOwnership) bool {
	return a.Role == "" && b.Role == "" && a.MemoryID == "" && b.MemoryID == "" && a.MemoryEpoch == 0 && b.MemoryEpoch == 0 &&
		!a.ParentRetired && !b.ParentRetired && a.Kind == runKindSandbox && b.Kind == runKindSandbox &&
		a.RunID == b.RunID && a.TaskID == b.TaskID && a.RetirementOperationID == b.RetirementOperationID &&
		a.RetirementCheckpointID == b.RetirementCheckpointID && a.RetirementInstanceID == b.RetirementInstanceID &&
		a.RetirementBaseDir == b.RetirementBaseDir
}

// The execution row owns R's physical cleanup, not the independent H process.
// Completion, deletion and checkpoint directory removal cannot settle Q.
func (o *Orchestrator) releaseInstanceRun(ctx context.Context, m store.RunPoolOwnership, record *artifact.CaptureRecord) error {
	if !record.RuntimeRetired {
		return errRetirementPending
	}
	return o.releaseInstanceRunWhenReady(ctx, m, record, false)
}

func (o *Orchestrator) releaseInstanceRunWhenReady(ctx context.Context, m store.RunPoolOwnership, record *artifact.CaptureRecord, fenced bool) error {
	state, err := o.retirementResourceState()
	if err != nil {
		return err
	}
	if record.RuntimeClientID != "" {
		if state == nil {
			return errRetirementPending
		}
		account, found, err := state.ClientAccount(m.TaskID, record.RuntimeClientID)
		if err != nil {
			return err
		}
		if !found || account.Role != resource.RoleRuntime || account.Phase != resource.PhaseReleased {
			return errRetirementPending
		}
	} else {
		objects, err := holder.NewStore(filepath.Join(m.RetirementBaseDir, "checkpoint"))
		if err != nil {
			return err
		}
		if record.GroupID != "" {
			g, _, err := checkpoint.ReadRecord(filepath.Join(m.RetirementBaseDir, "checkpoint"), record.GroupID)
			if err != nil {
				return err
			}
			alive, err := g.Producer.Alive()
			if err != nil {
				return err
			}
			if alive {
				return errRetirementPending
			}
		} else {
			object, err := objects.Read(record.MemoryID)
			if err != nil {
				return err
			}
			var frozen memorycheckpoint.FrozenObject
			if err = json.Unmarshal(object.Origin.Descriptor, &frozen); err != nil {
				return err
			}
			if err = frozen.Validate(); err != nil {
				return err
			}
			alive, err := frozen.Producer.Alive()
			if err != nil {
				return err
			}
			if alive {
				return errRetirementPending
			}
		}
	}
	if !fenced {
		if err = o.fenceSandboxRunnerUnit(ctx, m.RunID); err != nil {
			return err
		}
	}
	return o.runs.forget(m.RunID)
}

// A producer can die after H becomes independent but before publishing its
// execution fence. Confirm exact process death and fence that RunID before
// advancing logical retirement. Content availability and CID settlement remain
// separate: loss preserves the previous source through normal dead-run recovery.
func (o *Orchestrator) recoverInstanceExecution(ctx context.Context, m store.RunPoolOwnership, record *artifact.CaptureRecord) (*artifact.CaptureRecord, error) {
	if record.RuntimeRetired || record.Deleted {
		return record, nil
	}
	directory := filepath.Join(m.RetirementBaseDir, "checkpoint")
	if record.GroupID != "" {
		g, object, err := checkpoint.ReadRecord(directory, record.GroupID)
		if err != nil {
			return nil, err
		}
		alive, err := g.Producer.Alive()
		if err != nil || alive {
			return record, err
		}
		if err = o.fenceSandboxRunnerUnit(ctx, m.RunID); err != nil {
			return record, errors.Join(errRetirementPending, err)
		}
		objects, err := holder.NewStore(directory)
		if err != nil {
			return nil, err
		}
		if err = objects.Update(object.ID, object.Owner, func(r *holder.Record) error { r.ExecutionRetired = true; return nil }); err != nil {
			return nil, err
		}
		return o.readRunCapture(ctx, m)
	}
	frozen, object, err := memorycheckpoint.ReadObject(directory, record.MemoryID)
	if err != nil {
		return nil, err
	}
	alive, err := frozen.Producer.Alive()
	if err != nil || alive {
		return record, err
	}
	if err = o.fenceSandboxRunnerUnit(ctx, m.RunID); err != nil {
		return record, errors.Join(errRetirementPending, err)
	}
	objects, err := holder.NewStore(directory)
	if err != nil {
		return nil, err
	}
	if err = objects.Update(object.ID, object.Owner, func(r *holder.Record) error {
		r.ExecutionRetired = true
		return nil
	}); err != nil {
		return nil, err
	}
	return o.readRunCapture(ctx, m)
}
