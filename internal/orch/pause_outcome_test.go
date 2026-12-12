package orch

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/launcher"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
)

func confirmTestPauseRecovery(o *Orchestrator, sb *types.Sandbox, lc *countingLauncher) {
	lc.listedUnits = []launcher.Unit{{Name: o.runs.unit(sb.RunID), ActiveState: "active"}}
	o.pauseOutcomeReader = func(context.Context, *types.Sandbox) (string, error) { return "recovered", nil }
}

func TestPauseOutcomeWireIdentity(t *testing.T) {
	for _, field := range []string{"valid", "legacy", "checkpoint_id", "instance_id", "run_id", "sandbox_id", "lifecycle_version"} {
		t.Run(field, func(t *testing.T) {
			sb := &types.Sandbox{ID: "sid", InstanceID: "instance", RunID: "run", PauseCheckpointID: "attempt", RunDir: shortOrchestratorTestDir(t)}
			l, err := net.Listen("unix", filepath.Join(sb.RunDir, "ctl.sock"))
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			done := make(chan error, 1)
			go func() {
				c, err := l.Accept()
				if err != nil {
					done <- err
					return
				}
				defer c.Close()
				var req struct {
					Type  string         `json:"type"`
					Query map[string]any `json:"capture_state_query"`
				}
				if err = ctl.ReadMessage(c, &req); err != nil {
					done <- err
					return
				}
				q := req.Query
				if req.Type != ctl.TypeCaptureStateRequest || q["sandbox_id"] != sb.ID || q["instance_id"] != sb.InstanceID || q["run_id"] != sb.RunID || q["checkpoint_id"] != sb.PauseCheckpointID {
					done <- fmt.Errorf("bad selector: %+v", req)
					return
				}
				q["lifecycle_version"] = ctl.CheckpointLifecycleVersion
				q["runtime_outcome"] = "recovered"
				switch field {
				case "valid":
				case "legacy":
					delete(q, "checkpoint_id")
					delete(q, "runtime_outcome")
				case "lifecycle_version":
					q[field] = 0
				default:
					q[field] = "stale"
				}
				done <- ctl.WriteMessage(c, map[string]any{"type": ctl.TypeCaptureStateResponse, "capture_state": q})
			}()
			got, err := readPauseOutcome(context.Background(), sb)
			if e := <-done; e != nil {
				t.Fatal(e)
			}
			if (err == nil && got == "recovered") != (field == "valid") {
				t.Fatalf("got %q err %v", got, err)
			}
		})
	}
}

func TestPauseOutcomeRetirement(t *testing.T) {
	ctx := context.Background()
	for _, aborted := range []bool{false, true} {
		for _, outcome := range []string{"recovered", "unchanged", "terminating"} {
			t.Run(fmt.Sprintf("aborted=%v/%s", aborted, outcome), func(t *testing.T) {
				f, m := unstartedCaptureFixture(t)
				setSandboxFinalizerUnitState(t, f, "active")
				f.sb.PauseCheckpointID = m.RetirementCheckpointID
				if err := f.o.st.Put(ctx, f.sb); err != nil {
					t.Fatal(err)
				}
				if aborted {
					testCaptureRecord(t, f, m, func(r *memorycheckpoint.CaptureRecord) { r.Committed, r.RuntimeRetired, r.Aborted = false, false, true })
				}
				events, stop := f.o.Subscribe()
				defer stop()
				state := "recovering"
				f.o.pauseOutcomeReader = func(context.Context, *types.Sandbox) (string, error) { return state, nil }
				if err := f.o.reconcileRetiredRun(ctx, m); !errors.Is(err, errCaptureOutcomePending) {
					t.Fatalf("early outcome %v", err)
				}
				assertUnstartedCapturePending(t, f, m)
				if len(events) != 0 {
					t.Fatal("published while recovery incomplete")
				}
				state = outcome
				if err := f.o.reconcileRetiredRun(ctx, m); err != nil {
					t.Fatal(err)
				}
				row, err := f.o.st.Get(ctx, f.sb.ID)
				if err != nil || row.PauseCheckpointID != "" || row.ResumeSource != f.sb.ResumeSource {
					t.Fatalf("row %v %v", row, err)
				}
				want := types.StateRunning
				if outcome == "terminating" {
					want = types.StateDead
				}
				if row.State != want {
					t.Fatalf("state %s want %s", row.State, want)
				}
				if row.State == types.StateRunning && (row.RunID != f.sb.RunID || row.VswitchPort != f.sb.VswitchPort) {
					t.Fatal("lost ownership")
				}
				if len(events) == 0 {
					t.Fatal("missing final route")
				}
				for len(events) > 0 {
					if e := <-events; e.Route.State == string(types.StateRunning) && want != types.StateRunning {
						t.Fatal("published terminal guest as running")
					}
				}
			})
		}
	}
}

func beginTestPause(t *testing.T, f sandboxFinalizerFixture, id string, placement *store.RecoveryPlacement) *types.Sandbox {
	t.Helper()
	ctx := context.Background()
	sb, err := f.o.st.Get(ctx, f.sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	sb.PauseCheckpointID = id
	if changed, err := f.o.st.BeginPause(ctx, sb, placement); err != nil || !changed {
		t.Fatalf("begin %t %v", changed, err)
	}
	sb, err = f.o.st.Get(ctx, sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	return sb
}

func TestPauseOutcomeRetryWithActiveSession(t *testing.T) {
	f := pendingPauseFixture(t)
	ctx := context.Background()
	if _, ok, err := f.o.RegisterRunSession(ctx, runKindSandbox, f.sb.RunID); err != nil || !ok {
		t.Fatalf("session %t %v", ok, err)
	}
	placement := store.RecoveryPlacement{SourcePool: "p", Budget: 99}
	sb := beginTestPause(t, f, "one", &placement)
	installStoreTrigger(t, f.dbPath, `CREATE TRIGGER fail_rollback BEFORE UPDATE OF state ON sandboxes WHEN NEW.state='running' BEGIN SELECT RAISE(ABORT,'try later'); END`)
	events, stop := f.o.Subscribe()
	defer stop()
	if err := f.o.rollbackPause(ctx, sb); err == nil {
		t.Fatal("ignored db failure")
	}
	if actual, err := f.o.st.RecoveryPlacement(ctx, sb.ID); err != nil || actual != placement || len(events) > 0 {
		t.Fatalf("partial rollback %+v %v", actual, err)
	}
	f.o.pauseOutcomeReader = func(context.Context, *types.Sandbox) (string, error) { return "", io.EOF }
	unlock := f.o.lifecycle.Lock(sb.ID)
	f.o.retryUnstartedPause(sb)
	unlock()
	installStoreTrigger(t, f.dbPath, "DROP TRIGGER fail_rollback")
	drainRunEnds(t, f.o)
	row, err := f.o.st.Get(ctx, sb.ID)
	if err != nil || row.State != types.StateRunning || row.PressureVersion != sb.PressureVersion+1 || row.PressureSinceUnixNano != 0 || row.ResourceObligation || row.PauseReason != "" || row.PauseCheckpointID != "" {
		t.Fatalf("rollback failed %+v %v", row, err)
	}
	if actual, err := f.o.st.RecoveryPlacement(ctx, sb.ID); err != nil || actual != (store.RecoveryPlacement{}) || len(events) != 1 {
		t.Fatalf("placement %+v events %d err %v", actual, len(events), err)
	}
}

func TestPauseOutcomeStaleRollback(t *testing.T) {
	ctx := context.Background()
	f := pendingPauseFixture(t)
	a := beginTestPause(t, f, "a", nil)
	if err := f.o.rollbackPause(ctx, a); err != nil {
		t.Fatal(err)
	}
	b := beginTestPause(t, f, "b", nil)
	if ok, err := f.o.st.RollbackPause(ctx, a); ok || err != nil {
		t.Fatalf("stale rollback %v %v", ok, err)
	}
	if ok, err := f.o.st.CommitPauseAttempt(ctx, a.ID, a.RunID, a.PauseCheckpointID, types.ResumeSource{Kind: types.ResumeSourceSnapshot, Ref: checkpointSnapshotRef, SandboxRef: checkpointSandboxRef}, "", nil); ok || err != nil {
		t.Fatalf("stale commit %v %v", ok, err)
	}
	events, stop := f.o.Subscribe()
	defer stop()
	f.o.pauseOutcomeReader = func(context.Context, *types.Sandbox) (string, error) { return "", io.EOF }
	if _, err := f.o.recoverCaptureOutcome(ctx, b, nil, types.ResumeSource{}, io.EOF); !errors.Is(err, errCaptureOutcomePending) {
		t.Fatal("disk EOF revived original")
	}
	f.o.runEndActive = map[string]*sandboxRunEndWork{b.RunID: {unknownAttempt: "a", unknownSince: time.Now().Add(-time.Hour), unstartedAttempt: "a"}}
	if err := f.o.checkDisconnectedRunOnce(ctx, runKindSandbox, b.RunID); !errors.Is(err, errCaptureOutcomePending) {
		t.Fatalf("stale timer %v", err)
	}
	if len(events) != 0 {
		t.Fatal("published unknown attempt")
	}
	f.o.runEndActive[b.RunID].unknownSince = time.Now().Add(-time.Hour)
	if err := f.o.checkDisconnectedRunOnce(ctx, runKindSandbox, b.RunID); err != nil {
		t.Fatal(err)
	}
	row, err := f.o.st.Get(ctx, b.ID)
	if err != nil || row.State != types.StateDead {
		t.Fatalf("failed to fence after grace %v %v", row, err)
	}
	for len(events) > 0 {
		if e := <-events; e.Route.State == string(types.StateRunning) {
			t.Fatal("transient running")
		}
	}
}

func TestPauseOutcomeRecoveryAndExitRace(t *testing.T) {
	ctx := context.Background()
	f := pendingPauseFixture(t)
	sb := beginTestPause(t, f, "attempt", nil)
	f.o.pauseOutcomeReader = func(context.Context, *types.Sandbox) (string, error) { return "recovered", nil }
	if _, err := f.o.recoverCaptureOutcome(ctx, sb, nil, types.ResumeSource{}, io.EOF); err != io.EOF {
		t.Fatalf("missing proof %v", err)
	}
	events, stop := f.o.Subscribe()
	defer stop()
	result := types.SandboxExecutionResult{SID: sb.ID, RunID: sb.RunID, Stage: types.SandboxResultRun}
	if ok, err := f.o.st.AcceptSandboxExecutionResult(ctx, sb.ID, sb.RunID, result); err != nil || !ok {
		t.Fatalf("result %v %v", ok, err)
	}
	if err := f.o.rollbackPause(ctx, sb); !errors.Is(err, errCaptureOutcomePending) {
		t.Fatalf("accepted stale recovery %v", err)
	}
	if err := f.o.checkDisconnectedRunOnce(ctx, runKindSandbox, sb.RunID); err != nil {
		t.Fatal(err)
	}
	row, err := f.o.st.Get(ctx, sb.ID)
	if err != nil || row.State != types.StateDead || row.ExecutionResult == nil {
		t.Fatalf("terminal row %+v err %v", row, err)
	}
	for len(events) > 0 {
		if e := <-events; e.Route.State == string(types.StateRunning) {
			t.Fatal("published running after exit")
		}
	}
}

func TestPauseOutcomeRestart(t *testing.T) {
	f := pendingPauseFixture(t)
	ctx := context.Background()
	sb := beginTestPause(t, f, "attempt", nil)
	// Reconciliation starts before a parent can reopen the config socket.
	f.o.pauseOutcomeReader = func(_ context.Context, current *types.Sandbox) (string, error) {
		if current.PauseCheckpointID != sb.PauseCheckpointID {
			return "", io.EOF
		}
		return "unchanged", nil
	}
	if err := f.o.ReconcileSandboxes(ctx); err != nil {
		t.Fatal(err)
	}
	drainRunEnds(t, f.o)
	row, err := f.o.st.Get(ctx, sb.ID)
	if err != nil || row.State != types.StateRunning || row.PauseCheckpointID != "" || row.RunID != sb.RunID {
		t.Fatalf("restart %+v %v", row, err)
	}
}

func TestPauseOutcomeStopFailureNeverReopens(t *testing.T) {
	f := pendingPauseFixture(t)
	ctx := context.Background()
	sb := beginTestPause(t, f, "attempt", nil)
	state := "terminating"
	f.o.pauseOutcomeReader = func(context.Context, *types.Sandbox) (string, error) { return state, nil }
	events, stop := f.o.Subscribe()
	defer stop()
	f.lc.stopErr = io.EOF
	if err := f.o.checkDisconnectedRunOnce(ctx, runKindSandbox, sb.RunID); err == nil {
		t.Fatal("stop failed")
	}
	row, err := f.o.st.Get(ctx, sb.ID)
	if err != nil || row.DeadRunID != sb.RunID || row.State != types.StatePausing {
		t.Fatalf("lost stop decision %+v %v", row, err)
	}
	if ok, err := f.o.st.RollbackPause(ctx, sb); ok || err != nil {
		t.Fatalf("reopened during stop %v %v", ok, err)
	}
	f.lc.stopErr = nil
	state = "recovered"
	if err := f.o.checkDisconnectedRunOnce(ctx, runKindSandbox, sb.RunID); err != nil {
		t.Fatal(err)
	}
	row, err = f.o.st.Get(ctx, sb.ID)
	if err != nil || row.State != types.StateDead {
		t.Fatalf("row %+v %v", row, err)
	}
	for len(events) > 0 {
		if e := <-events; e.Route.State == string(types.StateRunning) {
			t.Fatal("reopened after stop")
		}
	}
}

func TestPauseOutcomeRechecksAfterRollbackWriteError(t *testing.T) {
	f := pendingPauseFixture(t)
	ctx := context.Background()
	sb := beginTestPause(t, f, "attempt", nil)
	state := "recovered"
	f.o.pauseOutcomeReader = func(context.Context, *types.Sandbox) (string, error) { return state, nil }
	events, stop := f.o.Subscribe()
	defer stop()
	installStoreTrigger(t, f.dbPath, `CREATE TRIGGER fail_rollback BEFORE UPDATE OF state ON sandboxes WHEN NEW.state='running' BEGIN SELECT RAISE(ABORT,'try later'); END`)
	if err := f.o.checkDisconnectedRunOnce(ctx, runKindSandbox, sb.RunID); err == nil {
		t.Fatal("missing rollback failure")
	}
	installStoreTrigger(t, f.dbPath, "DROP TRIGGER fail_rollback")
	state = "terminating"
	if err := f.o.checkDisconnectedRunOnce(ctx, runKindSandbox, sb.RunID); err != nil {
		t.Fatal(err)
	}
	row, err := f.o.st.Get(ctx, sb.ID)
	if err != nil || row.State != types.StateDead {
		t.Fatalf("row %+v %v", row, err)
	}
	for len(events) > 0 {
		if e := <-events; e.Route.State == string(types.StateRunning) {
			t.Fatal("reused previous proof")
		}
	}
}

func TestPauseOutcomeRejectionWithoutProof(t *testing.T) {
	f, m := unstartedCaptureFixture(t)
	ctx := context.Background()
	f.sb.PauseCheckpointID = m.RetirementCheckpointID
	if err := f.o.st.Put(ctx, f.sb); err != nil {
		t.Fatal(err)
	}
	testCaptureRecord(t, f, m, func(r *memorycheckpoint.CaptureRecord) { r.Committed, r.RuntimeRetired, r.Aborted = false, false, true })
	f.o.pauseOutcomeReader = func(context.Context, *types.Sandbox) (string, error) { return "unknown", nil }
	permit := &ctl.HostRetirementPermit{CheckpointID: m.RetirementCheckpointID, OperationID: m.RetirementOperationID}
	reject := exec.Command("sh", "-c", "exit 79").Run()
	if _, err := f.o.recoverCaptureOutcome(ctx, f.sb, permit, types.ResumeSource{}, reject); !errors.Is(err, errCaptureOutcomePending) {
		t.Fatalf("rejection permitted rollback %v", err)
	}
	assertUnstartedCapturePending(t, f, m)
}

// The paired Sandboxer regression holds the real maintenance source fence and
// verifies the wire transition. Keep the conductor's unknown-outcome deadline
// intact while testing both sides of it through the ctl socket and test store.
func TestPauseOutcomeMaintenanceBeyondUnknownDeadline(t *testing.T) {
	for _, tc := range []struct {
		name        string
		age         time.Duration
		maintenance bool
	}{
		{"short-maintenance", time.Second, true},
		{"long-maintenance", 31 * time.Second, true},
		{"genuinely-unknown", 31 * time.Second, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			f, m := unstartedCaptureFixture(t)
			setSandboxFinalizerUnitState(t, f, "active")
			f.sb.PauseCheckpointID = m.RetirementCheckpointID
			f.o.cfg.Paths.RunRoot = shortOrchestratorTestDir(t)
			f.sb.RunDir = filepath.Join(f.o.cfg.Paths.RunRoot, "sandboxes", f.sb.ID)
			if err := os.MkdirAll(f.sb.RunDir, 0700); err != nil {
				t.Fatal(err)
			}
			if err := f.o.st.Put(ctx, f.sb); err != nil {
				t.Fatal(err)
			}
			f.o.pauseOutcomeReader = nil
			f.o.runEndActive = map[string]*sandboxRunEndWork{f.sb.RunID: {}}
			socket, err := net.Listen("unix", filepath.Join(f.sb.RunDir, "ctl.sock"))
			if err != nil {
				t.Fatal(err)
			}
			var outcome atomic.Value
			outcome.Store("unknown")
			served := make(chan error, 1)
			go func() {
				for {
					c, err := socket.Accept()
					if errors.Is(err, net.ErrClosed) {
						served <- nil
						return
					}
					if err != nil {
						served <- err
						return
					}
					err = func() error {
						defer c.Close()
						if err := c.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
							return err
						}
						var req struct {
							Type  string         `json:"type"`
							Query map[string]any `json:"capture_state_query"`
						}
						if err := ctl.ReadMessage(c, &req); err != nil {
							return err
						}
						q := req.Query
						if req.Type != ctl.TypeCaptureStateRequest || q["sandbox_id"] != f.sb.ID || q["instance_id"] != f.sb.InstanceID || q["run_id"] != f.sb.RunID || q["checkpoint_id"] != m.RetirementCheckpointID {
							return fmt.Errorf("wrong attempt: %+v", req)
						}
						q["lifecycle_version"] = ctl.CheckpointLifecycleVersion
						q["runtime_outcome"] = outcome.Load().(string)
						return ctl.WriteMessage(c, map[string]any{"type": ctl.TypeCaptureStateResponse, "capture_state": q})
					}()
					if err != nil {
						served <- err
						return
					}
				}
			}()
			defer func() {
				socket.Close()
				select {
				case err := <-served:
					if err != nil {
						t.Error(err)
					}
				case <-time.After(3 * time.Second):
					t.Error("outcome socket did not stop")
				}
			}()
			if err := f.o.reconcileRetiredRun(ctx, m); !errors.Is(err, errCaptureOutcomePending) {
				t.Fatalf("initial unknown: %v", err)
			}
			assertUnstartedCapturePending(t, f, m)
			f.o.runEndMu.Lock()
			work := f.o.runEndActive[f.sb.RunID]
			if work.unknownAttempt != m.RetirementCheckpointID {
				f.o.runEndMu.Unlock()
				t.Fatal("unknown window did not start for exact attempt")
			}
			work.unknownSince = time.Now().Add(-tc.age)
			f.o.runEndMu.Unlock()
			if tc.maintenance {
				outcome.Store("recovering")
			}
			err = f.o.reconcileRetiredRun(ctx, m)
			if !tc.maintenance {
				if err != nil {
					t.Fatal(err)
				}
				assertUnstartedCaptureDead(t, f, m)
				if _, stops := f.lc.stopSnapshot(); stops == 0 {
					t.Fatal("genuinely unknown outcome did not retain fencing policy")
				}
				return
			}
			if !errors.Is(err, errCaptureOutcomePending) {
				t.Fatalf("maintenance beyond unknown window: %v", err)
			}
			assertUnstartedCapturePending(t, f, m)
			outcome.Store("unchanged")
			if err := f.o.reconcileRetiredRun(ctx, m); err != nil {
				t.Fatal(err)
			}
			row, err := f.o.st.Get(ctx, f.sb.ID)
			if err != nil || row.State != types.StateRunning || row.RunID != f.sb.RunID || row.PauseCheckpointID != "" || row.DeadRunID != "" {
				t.Fatalf("did not restore original run: %+v %v", row, err)
			}
			if _, stops := f.lc.stopSnapshot(); stops != 0 {
				t.Fatalf("stopped runtime rejected before capture: %d", stops)
			}
		})
	}
}
