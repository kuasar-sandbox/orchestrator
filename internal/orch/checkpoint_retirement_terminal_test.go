package orch

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/config"
	"github.com/kuasar-sandbox/orchestrator/internal/nodectl"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

func terminalRetirementRestart(t *testing.T, accepted bool) (sandboxFinalizerFixture, *Orchestrator, store.RunPoolOwnership, *checkpointHolderProcess) {
	t.Helper()
	f := pendingPauseFixture(t)
	stopRetirementWorkers(t, f.o)
	m := retiredTestOwnership(t, f)
	p := startCheckpointHolder(t, f, m, true)
	f.sb = cloneSandbox(f.sb)
	f.sb.RunID = "sr-00000000-0000-7000-8000-000000000288"
	f.sb.ResumeSource = types.ResumeSource{Kind: types.ResumeSourceSnapshot, Ref: checkpointSnapshotRef, SandboxRef: checkpointSandboxRef}
	if err := f.o.st.Put(context.Background(), f.sb); err != nil {
		t.Fatal(err)
	}
	if accepted {
		code := 137
		result := types.SandboxExecutionResult{SID: f.sb.ID, RunID: f.sb.RunID, Stage: types.SandboxResultRun, ExitCode: &code}
		if inserted, err := f.o.st.AcceptSandboxExecutionResult(context.Background(), f.sb.ID, f.sb.RunID, result); err != nil || !inserted {
			t.Fatalf("accept result: %t %v", inserted, err)
		}
	}
	f.o.cfg.ResourceListen = &config.ResourceListenConfig{Enabled: true}
	restarted := testOrchCfgAt(t, f.o.cfg, f.dbPath)
	restarted.lc, restarted.vs = f.lc, f.vs
	lifecycle, cancel := context.WithCancel(context.Background())
	restarted.SetLifecycleContext(lifecycle)
	t.Cleanup(func() { cancel(); drainRunEnds(t, restarted) })
	return f, restarted, m, p
}

func TestReconcileTerminalSuccessorWaitsForRuntimeAccountNotHolderSave(t *testing.T) {
	for _, accepted := range []bool{true, false} {
		for _, saved := range []bool{true, false} {
			t.Run(fmt.Sprintf("accepted=%t/saved=%t", accepted, saved), func(t *testing.T) {
				f, restarted, m, p := terminalRetirementRestart(t, accepted)
				if saved {
					fmt.Fprintln(p.in, "save")
					deadline := time.Now().Add(5 * time.Second)
					for !p.record(t).FileReady {
						if time.Now().After(deadline) {
							t.Fatal("save did not finish")
						}
						time.Sleep(time.Millisecond)
					}
				}
				// Startup reconciles source state before the controller inventories accounts.
				if err := restarted.ReconcileSandboxes(context.Background()); err != nil {
					t.Fatal(err)
				}
				if _, found, err := restarted.st.RunPoolOwnership(context.Background(), m.RunID); err != nil || !found {
					t.Fatalf("startup dropped R: %t %v", found, err)
				}
				if _, err := os.Stat(f.sb.BaseDir); err != nil {
					t.Fatal(err)
				}
				if err := restarted.ConfigureMemoryPressure(context.Background(), p.accounts.state, nodectl.NewAdmissionController(nodectl.AdmissionPolicy{}), nodectl.DefaultPressurePolicy()); err != nil {
					t.Fatal(err)
				}
				if err := restarted.ReconcileSandboxes(context.Background()); err != nil {
					t.Fatal(err)
				}
				if err := restarted.ensureRetiredMemoryReleased(context.Background(), f.sb.ID); !errors.Is(err, errRetirementPending) {
					t.Fatalf("unreleased R: %v", err)
				}
				if _, err := p.accounts.state.EndClient(p.accounts.runtime.ClientID); err != nil {
					t.Fatal(err)
				}
				drainRunEnds(t, restarted)
				dead, err := restarted.st.Get(context.Background(), f.sb.ID)
				if err != nil || dead == nil || dead.State != types.StateDead || dead.RunID != "" || dead.RunDir != "" || dead.BaseDir != f.sb.BaseDir || (dead.ExecutionResult != nil) != accepted {
					t.Fatalf("terminal retry: %+v %v", dead, err)
				}
				if accepted && dead.ExecutionResult.RunID != f.sb.RunID {
					t.Fatal("accepted result identity changed")
				}
				if _, found, err := restarted.st.RunPoolOwnership(context.Background(), m.RunID); err != nil || found {
					t.Fatalf("finished R remains: %t %v", found, err)
				}
				assertHolderBytes(t, p.open(t))
				if p.record(t).FileReady != saved {
					t.Fatal("Runtime cleanup changed holder save")
				}
				assertTerminatedDataRetained(t, f.sb)
			})
		}
	}
}

func TestReconcileTerminalRetirementReadErrorStillFails(t *testing.T) {
	for _, accepted := range []bool{true, false} {
		t.Run(fmt.Sprintf("accepted=%t", accepted), func(t *testing.T) {
			f, restarted, m, p := terminalRetirementRestart(t, accepted)
			path := filepath.Join(p.spec.Directory, ".holder", fmt.Sprintf("%x.json", sha256.Sum256([]byte(p.spec.ID))))
			if err := os.WriteFile(path, []byte("invalid capture record"), 0600); err != nil {
				t.Fatal(err)
			}
			var syntaxError *json.SyntaxError
			if err := restarted.ReconcileSandboxes(context.Background()); !errors.As(err, &syntaxError) {
				t.Fatalf("read error hidden: %v", err)
			}
			if _, found, err := restarted.st.RunPoolOwnership(context.Background(), m.RunID); err != nil || !found {
				t.Fatalf("lost R: %t %v", found, err)
			}
			if _, err := os.Stat(f.sb.BaseDir); err != nil {
				t.Fatal(err)
			}
		})
	}
}
