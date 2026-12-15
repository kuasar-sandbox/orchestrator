package orch

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
)

func waitForPausedRetry(t *testing.T, o *Orchestrator, sid string) {
	t.Helper()
	waitForSandbox(t, o, context.Background(), sid, func(*types.Sandbox) bool {
		o.pausedCleanupMu.Lock()
		defer o.pausedCleanupMu.Unlock()
		_, active := o.pausedCleanupActive[sid]
		return active
	}, "waiting for parent retirement")
}

func TestConnectWaitsForPausedRetirement(t *testing.T) {
	installExportCheckpointCleanup(t)
	f := newResumeModeFixture(t, types.ResumeSourceSandbox, true)
	o, sb := f.o, f.sb
	sb.RunID = "sr-00000000-0000-7000-8000-000000000287"
	if err := os.MkdirAll(filepath.Join(sb.BaseDir, "checkpoint"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(sb.RunDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := o.st.Put(f.ctx, sb); err != nil {
		t.Fatal(err)
	}
	owner := sandboxFinalizerFixture{o: o, sb: sb, lc: &sandboxFinalizerLauncher{unit: "sandbox-runner@" + sb.RunID + ".service"}}
	m := retiredTestOwnership(t, owner)
	testCaptureRecord(t, owner, m)
	// The fixture models retirement with a memory holder. The cold launch
	// must still honor this predecessor until the holder finishes saving.
	o.captureStateReader = func(_ context.Context, _ string, q ctl.CaptureStateQuery) (ctl.CaptureState, error) {
		return captureStateFor(q, true), nil
	}

	ctx, cancel := context.WithTimeout(f.ctx, 5*time.Second)
	defer cancel()
	const callers = 4
	done := make(chan error, callers)
	for range callers {
		go func() {
			_, err := o.Connect(ctx, sb.ID, f.apiKey, "", api.ConnectOptions{})
			done <- err
		}()
	}
	waitForPausedRetry(t, o, sb.ID)
	unlock := o.lifecycle.Lock(sb.ID)
	m.ParentRetired = true
	err := o.st.SaveRunPoolOwnership(ctx, m)
	unlock()
	if err != nil {
		t.Fatal(err)
	}
	for range callers {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	assertAcceptedAutoLaunch(t, f, types.LaunchCold)
	attempt, found := o.launches.Lookup(sb.ID)
	if !found {
		t.Fatal("missing resume attempt")
	}
	waitForLauncherStart(t, f.started)
	close(f.startGate)
	if err := attempt.wait(ctx); err != nil {
		t.Fatal(err)
	}
	assertArtifactLaunchMode(t, f.launchModes, types.LaunchCold)
	running, err := o.st.Get(ctx, sb.ID)
	if err != nil || running == nil || running.State != types.StateRunning {
		t.Fatalf("resume did not reach running: %v", err)
	}
	if n := f.launcher.starts.Load(); n != 1 {
		t.Fatalf("launcher starts = %d, want 1", n)
	}
}

func TestResumeRetirementRevalidatesPausedOwner(t *testing.T) {
	for _, outcome := range []string{"cancel", "delete", "replace", "repaused", "new-source"} {
		t.Run(outcome, func(t *testing.T) {
			f, _ := newExportDeleteFixture(t, types.ResumeSourceSandbox, false)
			o, sb := f.o, f.sb
			testCaptureRecord(t, f, retiredTestOwnership(t, f))
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := o.Connect(ctx, sb.ID, f.apiKey, "", api.ConnectOptions{})
				done <- err
			}()
			waitForPausedRetry(t, o, sb.ID)
			want := api.ErrSandboxChanged
			func() {
				unlock := o.lifecycle.Lock(sb.ID)
				defer unlock()
				next := cloneSandbox(sb)
				switch outcome {
				case "cancel":
					cancel()
					want = context.Canceled
					return
				case "delete", "replace":
					if err := o.st.Delete(ctx, sb.ID); err != nil {
						t.Fatal(err)
					}
					want = api.ErrNotFound
					if outcome == "delete" {
						return
					}
					next.InstanceID += "-new"
				case "repaused":
					next.PressureVersion++
				case "new-source":
					next.ResumeSource.Ref = "manifest://" + strings.Repeat("a", 64)
				}
				if err := o.st.Put(ctx, next); err != nil {
					t.Fatal(err)
				}
			}()
			if err := <-done; !errors.Is(err, want) {
				t.Fatalf("Connect = %v, want %v", err, want)
			}
			if _, found := o.launches.Lookup(sb.ID); found {
				t.Fatal("unexpected launch after ownership change")
			}
		})
	}
}

func TestRetirementWaitRecognizesOnlyNextResume(t *testing.T) {
	first := &types.Sandbox{State: types.StatePaused, RunID: "parent", PressureVersion: 7,
		ResumeSource: types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: "disk"}}
	w := pausedRetirementWait{first: first}
	next := *first
	next.RunID = "other"
	if w.canResume(&next) {
		t.Fatal("accepted another paused runner")
	}
	next.RunID, next.State, next.PressureVersion = "", types.StateStarting, 8
	if !w.canResume(&next) {
		t.Fatal("did not join the first resume")
	}
	next.ResumeSource.Ref = "another disk"
	if w.canResume(&next) {
		t.Fatal("joined a launch from another source")
	}
	next.ResumeSource, next.State, next.PressureVersion = first.ResumeSource, types.StateRunning, 9
	if !w.canResume(&next) {
		t.Fatal("did not recognize the completed resume")
	}
	next.PressureVersion++
	if w.canResume(&next) {
		t.Fatal("joined a later lifecycle generation")
	}
}

func TestConnectPendingRetirementHTTP(t *testing.T) {
	f, _ := newExportDeleteFixture(t, types.ResumeSourceSandbox, false)
	testCaptureRecord(t, f, retiredTestOwnership(t, f))
	req := httptest.NewRequest(http.MethodPost, "/sandboxes/"+f.sb.ID+"/connect", strings.NewReader("{}"))
	req.Header.Set("X-API-KEY", f.apiKey)
	rec := httptest.NewRecorder()
	api.New(f.o, "example.test", api.Resources{}, f.o.log).Handler().ServeHTTP(rec, req)
	var body struct {
		Code    int
		Message string
	}
	if rec.Code != http.StatusServiceUnavailable || json.Unmarshal(rec.Body.Bytes(), &body) != nil ||
		body.Code != rec.Code || body.Message != api.ErrResourceUnavailable.Error() {
		t.Fatalf("Connect = %d %s", rec.Code, rec.Body.String())
	}
	sb, err := f.o.st.Get(context.Background(), f.sb.ID)
	if err != nil || sb == nil || sb.State != types.StatePaused || sb.RunID != f.sb.RunID {
		t.Fatalf("pending owner changed: %+v, %v", sb, err)
	}
}

func TestResumePreservesPausedCleanupError(t *testing.T) {
	f, _ := newExportDeleteFixture(t, types.ResumeSourceSandbox, false)
	failure := errors.New("cannot remove paused run directory")
	f.o.removeSandboxRunDir = func(string) error { return errors.Join(errRetirementPending, failure) }
	_, err := f.o.Connect(context.Background(), f.sb.ID, f.apiKey, "", api.ConnectOptions{})
	if !errors.Is(err, failure) || errors.Is(err, api.ErrResourceUnavailable) {
		t.Fatalf("Connect = %v, want original cleanup failure", err)
	}
}
