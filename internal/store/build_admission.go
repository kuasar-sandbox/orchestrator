package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

// ErrBuildExecutionUnfit means a waiting Build can never fit the currently
// configured execution vector. It is distinct from temporary aggregate
// pressure so the FIFO scheduler can terminally reject the row instead of
// blocking every smaller Build behind it.
var ErrBuildExecutionUnfit = errors.New("build cannot fit configured execution limits")

var (
	// ErrBuildExecutionOwnership means a worker report no longer belongs to a
	// live claimed execution.
	ErrBuildExecutionOwnership = errors.New("build execution ownership lost")
	// ErrBuildResultConflict means the worker replayed a different result after
	// one immutable result had already been accepted.
	ErrBuildResultConflict = errors.New("build result conflicts with accepted result")
)

type BuildAdmissionUsage struct {
	RegistrationBuilds int64
	Registration       types.BuildResources
	ExecutionBuilds    int64
	Execution          types.BuildResources
	WaitingBuilds      int64
	OldestWaitingUnix  int64
}

// BuildUsage reconstructs both ledgers exclusively from durable Build rows.
func (s *Store) BuildUsage(ctx context.Context) (BuildAdmissionUsage, error) {
	usage, _, err := s.buildUsage(ctx, false)
	return usage, err
}

func (s *Store) BuildUsageDetails(ctx context.Context) (BuildAdmissionUsage, []*types.Build, error) {
	return s.buildUsage(ctx, true)
}

func (s *Store) buildUsage(ctx context.Context, details bool) (BuildAdmissionUsage, []*types.Build, error) {
	var builds []*types.Build
	rows, err := s.db.QueryContext(ctx, `SELECT status,resources_cpu,resources_memory,resources_storage,
		execution_claimed,waiting_unix,cancel_requested_unix,delete_requested_unix,build_id,template_id,run_id,execution_claimed_unix FROM builds ORDER BY created_unix,build_id`)
	if err != nil {
		return BuildAdmissionUsage{}, nil, fmt.Errorf("store: build admission usage: %w", err)
	}
	defer rows.Close()
	var usage BuildAdmissionUsage
	for rows.Next() {
		var status, buildID, templateID, runID string
		var claimedUnix int64
		var resources types.BuildResources
		var claimed int
		var waitingUnix, cancelUnix, deleteUnix int64
		if err := rows.Scan(&status, &resources.CPU, &resources.Memory, &resources.Storage, &claimed, &waitingUnix, &cancelUnix, &deleteUnix, &buildID, &templateID, &runID, &claimedUnix); err != nil {
			return BuildAdmissionUsage{}, nil, fmt.Errorf("store: build admission usage: %w", err)
		}
		if details {
			builds = append(builds, &types.Build{BuildID: buildID, TemplateID: templateID, Status: types.BuildState(status), Resources: resources, RunID: runID, WaitingUnix: waitingUnix, ExecutionClaimed: claimed != 0, ExecutionClaimedUnix: claimedUnix, CancelRequestedUnix: cancelUnix, DeleteRequestedUnix: deleteUnix})
		}
		executable := cancelUnix == 0 && deleteUnix == 0 && (types.BuildState(status) == types.BuildRegistered || types.BuildState(status) == types.BuildWaiting || types.BuildState(status) == types.BuildBuilding)
		if executable {
			usage.RegistrationBuilds++
			usage.Registration, err = usage.Registration.Add(resources)
			if err != nil {
				return BuildAdmissionUsage{}, nil, fmt.Errorf("store: registration usage: %w", err)
			}
		}
		if executable && types.BuildState(status) == types.BuildWaiting {
			usage.WaitingBuilds++
			if waitingUnix > 0 && (usage.OldestWaitingUnix == 0 || waitingUnix < usage.OldestWaitingUnix) {
				usage.OldestWaitingUnix = waitingUnix
			}
		}
		if claimed != 0 {
			usage.ExecutionBuilds++
			usage.Execution, err = usage.Execution.Add(resources)
			if err != nil {
				return BuildAdmissionUsage{}, nil, fmt.Errorf("store: execution usage: %w", err)
			}
		}
	}
	if err := rows.Err(); err != nil {
		return BuildAdmissionUsage{}, nil, fmt.Errorf("store: build admission usage: %w", err)
	}
	return usage, builds, nil
}

// ClaimBuildExecution is the execution-admission linearization point. The
// complete vector is checked in the same conditional UPDATE that changes the
// waiting row to building and records durable ownership.
func (s *Store) ClaimBuildExecution(ctx context.Context, buildID string, limit types.BuildAdmissionLimit, now time.Time) (bool, error) {
	b, err := s.GetBuild(ctx, buildID)
	if err != nil {
		return false, err
	}
	if b == nil || b.Status != types.BuildWaiting || b.ExecutionClaimed || b.CancelRequestedUnix != 0 || b.DeleteRequestedUnix != 0 {
		return false, nil
	}
	if !limit.AllowsOne(b.Resources) {
		return false, fmt.Errorf("%w: %s", ErrBuildExecutionUnfit, buildID)
	}
	// Unlimited policy dimensions still need representable durable sums, as
	// in BuildAdmissionLimit.AllowsAdd. AllowsOne checked each request above.
	headroom := func(configured, requested int64) int64 {
		if configured == 0 {
			configured = math.MaxInt64
		}
		return configured - requested
	}
	res, err := s.db.ExecContext(ctx, `UPDATE builds
		SET status=?, execution_claimed=1, execution_claimed_unix=?
		WHERE build_id=? AND template_id=? AND status=? AND execution_claimed=0 AND cancel_requested_unix=0 AND delete_requested_unix=0
		  AND (SELECT COUNT(*) FROM builds WHERE execution_claimed=1) <= ?
		  AND COALESCE((SELECT SUM(resources_cpu) FROM builds WHERE execution_claimed=1),0) <= ?
		  AND COALESCE((SELECT SUM(resources_memory) FROM builds WHERE execution_claimed=1),0) <= ?
		  AND COALESCE((SELECT SUM(resources_storage) FROM builds WHERE execution_claimed=1),0) <= ?`,
		string(types.BuildBuilding), now.Unix(), buildID, b.TemplateID, string(types.BuildWaiting),
		headroom(limit.MaxBuilds, 1),
		headroom(limit.Resources.CPU, b.Resources.CPU),
		headroom(limit.Resources.Memory, b.Resources.Memory),
		headroom(limit.Resources.Storage, b.Resources.Storage))
	if err != nil {
		return false, fmt.Errorf("store: claim build %s execution: %w", buildID, err)
	}
	changed, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("store: claim build %s execution rows: %w", buildID, err)
	}
	return changed == 1, nil
}

// BindBuildRun records the exact run-id before assignment publication.
// It cannot bind an unclaimed or already-assigned Build.
func (s *Store) BindBuildRun(ctx context.Context, buildID, runID string) (bool, error) {
	if runID == "" {
		return false, fmt.Errorf("store: bind build %s: empty run id", buildID)
	}
	res, err := s.db.ExecContext(ctx, `UPDATE builds SET run_id=?
		WHERE build_id=? AND status=? AND execution_claimed=1 AND run_id='' AND cancel_requested_unix=0 AND delete_requested_unix=0`,
		runID, buildID, string(types.BuildBuilding))
	if err != nil {
		return false, fmt.Errorf("store: bind build %s: %w", buildID, err)
	}
	changed, err := res.RowsAffected()
	return changed == 1, err
}

// AcceptBuildResult is the result-report linearization point. It persists the
// immutable result while status=building and the execution claim/runtime
// ownership are still retained. An identical retry is accepted idempotently;
// a different replay fails closed. Terminal persistence clears the result only
// after the unit and host runtime have been reclaimed.
func (s *Store) AcceptBuildResult(ctx context.Context, buildID, runID string, result types.BuildResult) (bool, error) {
	if buildID == "" || runID == "" {
		return false, fmt.Errorf("store: accept build result: build and run id are required")
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return false, fmt.Errorf("store: accept build %s result: %w", buildID, err)
	}
	canonical := string(encoded)
	updated, err := s.db.ExecContext(ctx, `UPDATE builds SET execution_result_json=?
		WHERE build_id=? AND run_id=? AND status=? AND execution_claimed=1
		  AND execution_result_json='' AND cancel_requested_unix=0 AND delete_requested_unix=0`,
		canonical, buildID, runID, string(types.BuildBuilding))
	if err != nil {
		return false, fmt.Errorf("store: accept build %s result: %w", buildID, err)
	}
	changed, err := updated.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("store: accept build %s result rows: %w", buildID, err)
	}
	if changed == 1 {
		return true, nil
	}

	var stored string
	err = s.db.QueryRowContext(ctx, `SELECT execution_result_json FROM builds
		WHERE build_id=? AND run_id=? AND status=? AND execution_claimed=1`,
		buildID, runID, string(types.BuildBuilding)).Scan(&stored)
	if errors.Is(err, sql.ErrNoRows) {
		return false, fmt.Errorf("%w: build %s run %s", ErrBuildExecutionOwnership, buildID, runID)
	}
	if err != nil {
		return false, fmt.Errorf("store: read accepted build %s result: %w", buildID, err)
	}
	if stored == canonical {
		return false, nil
	}
	if stored != "" {
		return false, fmt.Errorf("%w: build %s", ErrBuildResultConflict, buildID)
	}
	return false, fmt.Errorf("%w: build %s run %s", ErrBuildExecutionOwnership, buildID, runID)
}

// SetBuildRuntimePreparation atomically commits exact-run host ownership and
// the non-secret canonical final preparation. A restart must never see the port
// without the network/resources values needed to reconstruct its BuildSpec.
func (s *Store) SetBuildRuntimePreparation(ctx context.Context, buildID, runID, vswitchPort, floatingIP, portMAC, envdAccessToken, runtimePrepareJSON string) (bool, error) {
	if runID == "" || vswitchPort == "" || runtimePrepareJSON == "" {
		return false, fmt.Errorf("store: set build %s runtime preparation: run id, vswitch port, and preparation are required", buildID)
	}
	tokenEnc := ""
	var err error
	if envdAccessToken != "" {
		tokenEnc, err = s.box.EncryptString(envdAccessToken)
		if err != nil {
			return false, fmt.Errorf("store: set build %s runtime preparation: encrypt envd token: %w", buildID, err)
		}
	}
	res, err := s.db.ExecContext(ctx, `UPDATE builds
		SET runtime_vswitch_port=?,runtime_floating_ip=?,runtime_port_mac=?,runtime_envd_access_token_enc=?,runtime_prepare_json=?
		WHERE build_id=? AND status=? AND execution_claimed=1 AND run_id=?
		  AND runtime_vswitch_port='' AND runtime_prepare_json='' AND cancel_requested_unix=0 AND delete_requested_unix=0`,
		vswitchPort, floatingIP, portMAC, tokenEnc, runtimePrepareJSON,
		buildID, string(types.BuildBuilding), runID)
	if err != nil {
		return false, fmt.Errorf("store: set build %s runtime preparation: %w", buildID, err)
	}
	changed, err := res.RowsAffected()
	return changed == 1, err
}

// ClearBuildRuntimeNetwork releases a recovered Build's exact network assignment.
// The port may be its last recorded resource. Keep directory cleanup durable
// until PutBuildTerminal, without fabricating a claim or runtime preparation.
func (s *Store) ClearBuildRuntimeNetwork(ctx context.Context, b *types.Build) (bool, error) {
	if b == nil || b.BuildID == "" || b.TemplateID == "" || b.RuntimeVswitchPort == "" {
		return false, fmt.Errorf("store: clear build runtime network: build identity and port are required")
	}
	if b.ExecutionClaimed || b.ExecutionClaimedUnix != 0 || b.RunID != "" ||
		b.Phase != "" || b.PhaseSandboxID != "" || b.ExecutionResult != nil {
		return false, nil
	}
	res, err := s.db.ExecContext(ctx, `UPDATE builds
		SET runtime_vswitch_port='',runtime_floating_ip='',runtime_port_mac='',runtime_cleanup_pending=1
		WHERE build_id=? AND template_id=? AND run_id=''
		  AND execution_claimed=0 AND execution_claimed_unix=0
		  AND phase='' AND phase_sandbox_id='' AND execution_result_json=''
		  AND runtime_vswitch_port=? AND runtime_floating_ip=? AND runtime_port_mac=?`,
		b.BuildID, b.TemplateID, b.RuntimeVswitchPort, b.RuntimeFloatingIP, b.RuntimePortMAC)
	if err != nil {
		return false, fmt.Errorf("store: clear build %s runtime network: %w", b.BuildID, err)
	}
	changed, err := res.RowsAffected()
	return changed == 1, err
}

// ClearBuildRuntimeOwnership records that the exact assigned runner's connector
// preparation was released while retaining its execution claim until directory
// cleanup and the terminal Build commit complete.
func (s *Store) ClearBuildRuntimeOwnership(ctx context.Context, buildID, templateID, runID, vswitchPort string) (bool, error) {
	if buildID == "" || templateID == "" {
		return false, fmt.Errorf("store: clear build runtime ownership: build id and transient identity are required")
	}
	res, err := s.db.ExecContext(ctx, `UPDATE builds
		SET runtime_vswitch_port='',runtime_floating_ip='',runtime_port_mac='',runtime_envd_access_token_enc='',runtime_prepare_json=''
		WHERE build_id=? AND template_id=? AND run_id=? AND runtime_vswitch_port=?`,
		buildID, templateID, runID, vswitchPort)
	if err != nil {
		return false, fmt.Errorf("store: clear build %s runtime ownership: %w", buildID, err)
	}
	changed, err := res.RowsAffected()
	return changed == 1, err
}

func (s *Store) SetBuildPhase(ctx context.Context, buildID, phase, sandboxID, state string) error {
	var query string
	var args []any
	switch state {
	case "starting":
		query = `UPDATE builds SET phase=?,phase_sandbox_id=?
			WHERE build_id=? AND status=? AND execution_claimed=1
			  AND cancel_requested_unix=0 AND delete_requested_unix=0
			  AND (phase='' OR (phase=? AND phase_sandbox_id=?))`
		args = []any{phase, sandboxID, buildID, string(types.BuildBuilding), phase, sandboxID}
	case "finished":
		query = `UPDATE builds SET phase='',phase_sandbox_id=''
			WHERE build_id=? AND status=? AND execution_claimed=1
			  AND ((phase=? AND phase_sandbox_id=?) OR (phase='' AND phase_sandbox_id=''))`
		args = []any{buildID, string(types.BuildBuilding), phase, sandboxID}
	case "failed":
		// Keep the failed phase/SID visible until the Build terminal row is
		// committed, but fence stale events from a prior phase.
		query = `UPDATE builds SET phase=phase
			WHERE build_id=? AND status=? AND execution_claimed=1
			  AND phase=? AND phase_sandbox_id=?`
		args = []any{buildID, string(types.BuildBuilding), phase, sandboxID}
	default:
		return fmt.Errorf("store: set build %s phase: unknown state %q", buildID, state)
	}
	res, err := s.db.ExecContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("store: set build %s phase: %w", buildID, err)
	}
	changed, _ := res.RowsAffected()
	if changed != 1 {
		return fmt.Errorf("store: set build %s phase: %w", buildID, ErrBuildExecutionOwnership)
	}
	return nil
}

// ExpireBuild atomically terminates an untriggered or queued Build. It returns
// false if another lifecycle transition won first.
func (s *Store) ExpireBuild(ctx context.Context, buildID, templateID string, from types.BuildState, reason string) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("store: expire build %s: %w", buildID, err)
	}
	defer tx.Rollback()
	var metadataJSON string
	if err := tx.QueryRowContext(ctx, `SELECT metadata_json FROM builds
		WHERE build_id=? AND template_id=? AND status=? AND cancel_requested_unix=0 AND delete_requested_unix=0 AND `+buildOwnerFreeSQL, buildID, templateID, string(from)).Scan(&metadataJSON); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("store: expire build %s metadata: %w", buildID, err)
	}
	metadataJSON, err = terminalBuildMetadataJSON(metadataJSON)
	if err != nil {
		return false, fmt.Errorf("store: expire build %s metadata: %w", buildID, err)
	}
	res, err := tx.ExecContext(ctx, `UPDATE builds SET status=?,reason=?,execution_claimed=0,
		execution_claimed_unix=0,phase='',phase_sandbox_id='',metadata_json=?,
		finished_unix=unixepoch()
		WHERE build_id=? AND template_id=? AND status=? AND cancel_requested_unix=0 AND delete_requested_unix=0 AND `+buildOwnerFreeSQL,
		string(types.BuildError), reason, metadataJSON, buildID, templateID, string(from))
	if err != nil {
		return false, fmt.Errorf("store: expire build %s: %w", buildID, err)
	}
	changed, err := res.RowsAffected()
	if err != nil || changed != 1 {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM build_mmds_route_secret_values WHERE build_id=?`, buildID); err != nil {
		return false, fmt.Errorf("store: expire build %s MMDS cleanup: %w", buildID, err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("store: expire build %s: %w", buildID, err)
	}
	return true, nil
}
