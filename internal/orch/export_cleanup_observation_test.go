package orch

import (
	"context"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/routesync"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
)

// Consume the ownership update separately from a subsequent move's deletion.
// Exact event validation preserves the existing no-premature-delete assertions.
func assertExportPausedCleanupPublished(t *testing.T, o *Orchestrator, want *types.Sandbox, events <-chan routesync.Event, recorder *objectObserverRecorder) {
	t.Helper()
	if events != nil {
		select {
		case event := <-events:
			if event.Kind != routesync.TypeUpsert || !reflect.DeepEqual(event.Route, o.routeEntry(want)) {
				t.Fatalf("paused cleanup route = %+v, want ownership of %+v", event, want)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("export did not publish paused cleanup ownership")
		}
	}
	if recorder != nil {
		if kinds := recorder.sandboxKinds(); !reflect.DeepEqual(kinds, []string{"upsert"}) {
			t.Fatalf("paused cleanup observer events = %v", kinds)
		}
		recorder.reset()
	}
}

func TestExportPausedCleanupPublishesOwnershipAndPressure(t *testing.T) {
	for _, outcome := range []string{"keep-source", "publication-failure", "partial-cleanup", "run-dir-only"} {
		t.Run(outcome, func(t *testing.T) {
			fixture, _ := newExportDeleteFixture(t, types.ResumeSourceSnapshot, false)
			o, sb := fixture.o, fixture.sb
			sb.PauseReason = types.PauseReasonResource
			sb.ResourceObligation = true
			sb.PressureVersion = 7
			sb.PressureSinceUnixNano = time.Now().Add(-time.Minute).UnixNano()
			if outcome == "run-dir-only" {
				sb.RunID, sb.VswitchPort, sb.FloatingIP, sb.InnerIP, sb.PortMAC = "", "", "", "", ""
			}
			if err := o.st.Put(context.Background(), sb); err != nil {
				t.Fatal(err)
			}
			o.cache(sb)
			pressure := attachPressure(t, o)
			if p := pressure.PressureSnapshot(); p.Pending != 1 || p.Cleanup != 1 {
				t.Fatalf("fixture did not establish paused cleanup pressure: %+v", p)
			}
			recorder := &objectObserverRecorder{}
			o.SetExtensionObserver(recorder)
			events, unsubscribe := o.Subscribe()
			defer unsubscribe()
			fault := errors.New("injected export failure")
			if outcome == "partial-cleanup" {
				o.removeSandboxRunDir = func(string) error { return fault }
			}
			publishCalls := 0
			o.artifactPublisher = func(_ context.Context, source *types.Sandbox, artifactSource types.ResumeSource) (artifact.PublishReport, error) {
				publishCalls++
				if pausedCleanupPending(source) {
					t.Error("publisher received residual runtime ownership")
				}
				if outcome == "publication-failure" {
					return artifact.PublishReport{}, fault
				}
				return testPublicationReport(artifactSource.Kind, "manifest://"+strings.Repeat("d", 64)), nil
			}
			result, err := o.ExportSandbox(context.Background(), fixture.apiKey, sb.ID, true, true, "")
			if outcome == "publication-failure" || outcome == "partial-cleanup" {
				if !errors.Is(err, fault) || result.Result != "" {
					t.Fatalf("failed export = %+v, %v", result, err)
				}
			} else if err != nil || result.Validate() != nil {
				t.Fatalf("keep-source export = %+v, %v", result, err)
			}
			wantCalls, wantCleanup := 1, 0
			want := preparedExportSource(sb)
			if outcome == "partial-cleanup" {
				wantCalls, wantCleanup = 0, 1
				want.RunDir, want.EnvdUDS, want.CiUDS = sb.RunDir, sb.EnvdUDS, sb.CiUDS
			}
			if publishCalls != wantCalls {
				t.Fatalf("publish calls = %d, want %d", publishCalls, wantCalls)
			}
			current, err := o.st.Get(context.Background(), sb.ID)
			if err != nil || !reflect.DeepEqual(current, want) || !reflect.DeepEqual(o.lookup(sb.ID), want) {
				t.Fatalf("paused source or ownership diverged: %+v, %v", current, err)
			}
			if p := pressure.PressureSnapshot(); p.Cleanup != wantCleanup || p.Pending != 1 || p.Paused != 1 || p.ReservedMemory != 0 {
				t.Fatalf("cleanup pressure did not follow durable ownership: %+v", p)
			}
			if outcome != "run-dir-only" {
				assertExportPausedCleanupPublished(t, o, want, events, recorder)
			}
			if kinds := recorder.sandboxKinds(); len(kinds) != 0 {
				t.Fatalf("export emitted an extra observer event: %v", kinds)
			}
			select {
			case event := <-events:
				t.Fatalf("export emitted an extra route event: %+v", event)
			default:
			}
			if _, err := os.Stat(sb.ResumeSource.Ref); err != nil {
				t.Fatalf("export removed retained local source: %v", err)
			}
		})
	}
}

func TestExportWaitsForPausedRetirement(t *testing.T) {
	for _, outcome := range []string{"retired", "resumed", "repaused", "replaced", "canceled", "pending"} {
		t.Run(outcome, func(t *testing.T) {
			f, _ := newExportDeleteFixture(t, types.ResumeSourceSnapshot, true)
			o, sb := f.o, f.sb
			m := retiredTestOwnership(t, f)
			testCaptureRecord(t, f, m)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := o.ExportSandbox(ctx, f.apiKey, sb.ID, false, true, "")
				done <- err
			}()
			// Wait until the first cleanup attempt encountered the unretired parent.
			for {
				o.pausedCleanupMu.Lock()
				_, active := o.pausedCleanupActive[sb.ID]
				o.pausedCleanupMu.Unlock()
				if active {
					break
				}
				select {
				case err := <-done:
					t.Fatalf("export returned before retirement: %v", err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(time.Millisecond):
				}
			}
			var want error
			switch outcome {
			case "canceled":
				cancel()
				want = context.Canceled
			case "pending":
				want = api.ErrResourceUnavailable
			default:
				func() {
					unlock := o.lifecycle.Lock(sb.ID)
					defer unlock()
					if outcome == "retired" {
						m.ParentRetired = true
						if err := o.st.SaveRunPoolOwnership(ctx, m); err != nil {
							t.Fatal(err)
						}
						return
					}
					next := cloneSandbox(sb)
					want = api.ErrExportPreempted
					switch outcome {
					case "resumed":
						next.State = types.StateRunning
					case "repaused":
						next.ResumeSource.Ref = "manifest://" + strings.Repeat("a", 64)
					case "replaced":
						if err := o.st.Delete(ctx, sb.ID); err != nil {
							t.Fatal(err)
						}
						next.InstanceID += "-new"
						want = api.ErrNotFound
					}
					if err := o.st.Put(ctx, next); err != nil {
						t.Fatal(err)
					}
				}()
			}
			if err := <-done; !errors.Is(err, want) {
				t.Fatalf("export returned %v, want %v", err, want)
			}
		})
	}
}

func TestExportRetirementWaitDoesNotCrossResumeRollback(t *testing.T) {
	for _, mode := range []string{"keep", "move"} {
		t.Run(mode, func(t *testing.T) {
			f, _ := newExportDeleteFixture(t, types.ResumeSourceSnapshot, false)
			o, sb := f.o, f.sb
			ownership := retiredTestOwnership(t, f)
			testCaptureRecord(t, f, ownership)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			published := false
			o.artifactPublisher = func(_ context.Context, _ *types.Sandbox, source types.ResumeSource) (artifact.PublishReport, error) {
				published = true
				return testPublicationReport(source.Kind, "manifest://"+strings.Repeat("d", 64)), nil
			}
			done := startExport(o, ctx, f.apiKey, sb.ID, false, mode == "keep")
			waitForPausedRetry(t, o, sb.ID)

			// Complete both transitions under the lifecycle lock so the waiting
			// export can observe only the rolled-back pause with the same source.
			func() {
				unlock := o.lifecycle.Lock(sb.ID)
				defer unlock()
				ownership.ParentRetired = true
				if err := o.st.SaveRunPoolOwnership(ctx, ownership); err != nil {
					t.Fatal(err)
				}
				if err := o.cleanupPausedOwnership(ctx, cloneSandbox(sb)); err != nil {
					t.Fatal(err)
				}
				if _, ok, err := o.st.BeginResume(ctx, sb.ID, nil, 0, types.LaunchMemory, sb.RunDir, sb.EnvdUDS, sb.CiUDS); err != nil || !ok {
					t.Fatalf("BeginResume = %v, %v", ok, err)
				}
				starting, err := o.st.Get(ctx, sb.ID)
				if err != nil {
					t.Fatal(err)
				}
				if ok, err := o.st.RollbackStartingPaused(ctx, starting); err != nil || !ok {
					t.Fatalf("RollbackStartingPaused = %v, %v", ok, err)
				}
			}()

			got := waitExportResult(t, done)
			if !errors.Is(got.err, api.ErrExportPreempted) || got.result != "" || published {
				t.Errorf("stale export produced result=%v, error=%v, published=%v", got.result != "", got.err, published)
			}
			current, err := o.st.Get(ctx, sb.ID)
			if err != nil || current == nil || current.State != types.StatePaused || current.ResumeSource != sb.ResumeSource {
				t.Fatalf("expected the same paused source after rollback, store error: %v", err)
			}
		})
	}
}
