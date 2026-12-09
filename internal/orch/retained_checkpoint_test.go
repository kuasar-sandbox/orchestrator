package orch

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/config"
	"github.com/kuasar-sandbox/orchestrator/internal/sandboxcfg"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
)

func TestPauseCheckpointReturnsCaptureIDAndRejectsFullQuota(t *testing.T) {
	o, sb, key, _, _, args := newCheckpointPauseFixture(t, checkpointOrchestratorConfig(t, config.CheckpointLocal), "")
	diskCheckpointReleaseLifecycle(t, o)
	ctx := context.Background()
	id, err := o.Pause(ctx, sb.ID, key, sandboxcfg.CaptureRequest{Kind: types.CaptureSnapshot, Checkpoint: true})
	if err != nil || id == "" {
		t.Fatalf("checkpoint pause=%s %v", id, err)
	}
	_, captureID := splitNamedCheckpointArgs(t, readCheckpointArgs(t, args))
	if id != captureID.String() {
		t.Fatalf("returned %s, captured %s", id, captureID)
	}
	retained, err := o.st.Checkpoint(ctx, sb.ID)
	if err != nil || retained == nil || retained.ID != id {
		t.Fatalf("retained=%+v %v", retained, err)
	}
	if _, err := o.Pause(ctx, sb.ID, key, sandboxcfg.CaptureRequest{Kind: types.CaptureSandbox, Checkpoint: true}); !errors.Is(err, api.ErrCheckpointLimit) {
		t.Fatalf("quota=%v", err)
	}
	// Model a caller that lost the successful Pause response: discover the ID
	// from durable state and clean it up through the existing delete operation.
	listed, err := o.ListCheckpoints(ctx, key, sb.ID)
	if err != nil || len(listed) != 1 || listed[0].CheckpointID != id || !listed[0].Memory {
		t.Fatalf("recovered checkpoint=%+v %v", listed, err)
	}
	if err := o.DeleteCheckpoint(ctx, key, sb.ID, listed[0].CheckpointID); err != nil {
		t.Fatal(err)
	}
	current, err := o.st.Get(ctx, sb.ID)
	if err != nil || current.State != types.StatePaused || current.ResumeSource != retained.Source {
		t.Fatal("consumption damaged current resume source")
	}
	if got, err := o.ListCheckpoints(ctx, key, sb.ID); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("deleted checkpoint list=%+v %v", got, err)
	}
	if err := o.st.CheckCheckpointQuota(ctx, sb.ID); err != nil {
		t.Fatalf("cleanup did not release quota: %v", err)
	}
}

func TestListCheckpointsDurableMetadata(t *testing.T) {
	ctx := context.Background()
	cfg := &config.Config{}
	dbPath := filepath.Join(t.TempDir(), "checkpoints.db")
	o := testOrchCfgAt(t, cfg, dbPath)
	secret, key := defaultTestCredentials(t, strings.Repeat("1", 64))
	sb := &types.Sandbox{ID: "list-checkpoints", Profile: types.ProfileBare, State: types.StatePausing, RunID: "run", APISecret: secret, ManifestKey: strings.Repeat("1", 64), MaxCheckpoints: 3}
	materializeTestSandboxCredentials(t, sb)
	for _, cp := range []struct {
		id     string
		source types.ResumeSource
	}{
		{"b-memory", types.ResumeSource{Kind: types.ResumeSourceSnapshot, Ref: "file://private.snapshot", SandboxRef: "file://private.sandbox"}},
		{"a-disk", types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: "file://private.sandbox"}},
		{"", types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: "file://ordinary.sandbox"}},
	} {
		if err := o.st.Put(ctx, sb); err != nil {
			t.Fatal(err)
		}
		if ok, err := o.st.CommitPaused(ctx, sb.ID, sb.RunID, cp.source, cp.id); err != nil || !ok {
			t.Fatalf("commit=%v %v", ok, err)
		}
	}
	sb.ResumeSource = types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: "file://ordinary.sandbox"}
	want := []api.CheckpointInfo{{CheckpointID: "a-disk"}, {CheckpointID: "b-memory", Memory: true}}
	for _, state := range []types.State{types.StatePaused, types.StateStarting, types.StateRunning, types.StatePausing, types.StateDead, types.StateDeleting} {
		sb.State = state
		sb.DeadUnix = 0
		if state == types.StateDead {
			sb.RunID = ""
			sb.DeadUnix = 1
		}
		if state == types.StateStarting {
			sb.LaunchMode = types.LaunchCold
		} else {
			sb.LaunchMode = ""
		}
		if err := o.st.Put(ctx, sb); err != nil {
			t.Fatal(err)
		}
		before, err := o.st.Get(ctx, sb.ID)
		if err != nil {
			t.Fatal(err)
		}
		// Even a lifecycle operation that owns physical cleanup must not block
		// this metadata query.
		unlock := o.lifecycle.Lock(sb.ID)
		got, err := o.ListCheckpoints(ctx, key, sb.ID)
		unlock()
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: list=%+v %v", state, got, err)
		}
		after, err := o.st.Get(ctx, sb.ID)
		if err != nil || !reflect.DeepEqual(before, after) {
			t.Fatalf("%s: query changed parent", state)
		}
	}
	_, foreignKey := defaultTestCredentials(t, strings.Repeat("2", 64))
	if _, err := o.ListCheckpoints(ctx, foreignKey, sb.ID); !errors.Is(err, api.ErrNotFound) {
		t.Fatalf("foreign owner=%v", err)
	}
	if _, err := o.ListCheckpoints(ctx, key, "missing"); !errors.Is(err, api.ErrNotFound) {
		t.Fatalf("missing=%v", err)
	}
	if err := o.st.Close(); err != nil {
		t.Fatal(err)
	}
	o = testOrchCfgAt(t, cfg, dbPath)
	if got, err := o.ListCheckpoints(ctx, key, sb.ID); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("reopened list=%+v %v", got, err)
	}
	if err := o.st.Delete(ctx, sb.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := o.ListCheckpoints(ctx, key, sb.ID); !errors.Is(err, api.ErrNotFound) {
		t.Fatalf("deleted parent=%v", err)
	}
}

func TestListCheckpointsConcurrentParentReplacement(t *testing.T) {
	o := testOrchCfg(t, &config.Config{})
	ctx := context.Background()
	manifestKey := strings.Repeat("1", 64)
	secretA, keyA := defaultTestCredentials(t, manifestKey)
	secretB, _ := defaultTestCredentials(t, strings.Repeat("2", 64))
	done := make(chan struct{})
	listed := make(chan struct{})
	go func() {
		defer close(listed)
		for {
			select {
			case <-done:
				return
			default:
			}
			items, err := o.ListCheckpoints(ctx, keyA, "replacement")
			if err != nil && !errors.Is(err, api.ErrNotFound) {
				t.Errorf("list during replacement: %v", err)
				return
			}
			for _, item := range items {
				if item.CheckpointID != "owner-a" {
					t.Errorf("foreign checkpoint exposed: %+v", item)
					return
				}
			}
		}
	}()
	defer func() { close(done); <-listed }()
	for i := 0; i < 40; i++ {
		if err := o.st.Delete(ctx, "replacement"); err != nil {
			t.Fatal(err)
		}
		secret, id := secretA, "owner-a"
		if i%2 == 1 {
			secret, id = secretB, "owner-b"
		}
		sb := &types.Sandbox{ID: "replacement", Profile: types.ProfileBare, State: types.StatePausing, RunID: "run", APISecret: secret, ManifestKey: manifestKey}
		materializeTestSandboxCredentials(t, sb)
		if err := o.st.Put(ctx, sb); err != nil {
			t.Fatal(err)
		}
		if ok, err := o.st.CommitPaused(ctx, sb.ID, sb.RunID, types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: "file://private.sandbox"}, id); err != nil || !ok {
			t.Fatalf("commit=%v %v", ok, err)
		}
	}
}

func TestRetainedCheckpointExportSurvivesConcurrentResume(t *testing.T) {
	for _, toTemplate := range []bool{false, true} {
		t.Run(map[bool]string{false: "migration", true: "template"}[toTemplate], func(t *testing.T) {
			f := newExportResumeFixture(t)
			id := retainExportFixture(t, f)
			publisher := newBlockingExportPublisher("manifest://" + strings.Repeat("d", 64))
			t.Cleanup(publisher.Release)
			f.o.artifactPublisher = publisher.Publish
			done := make(chan error, 1)
			go func() { _, err := f.o.ExportSandbox(f.ctx, f.apiKey, f.sb.ID, toTemplate, false, id); done <- err }()
			waitPublisherStarted(t, publisher)
			// Metadata listing must remain available while Export owns the source.
			listed, err := f.o.ListCheckpoints(f.ctx, f.apiKey, f.sb.ID)
			if err != nil || len(listed) != 1 || listed[0].CheckpointID != id {
				t.Fatalf("publishing list=%+v %v", listed, err)
			}
			current, err := f.o.Connect(f.ctx, f.sb.ID, f.apiKey, "", api.ConnectOptions{})
			if err != nil || current.State != types.StateStarting {
				t.Fatalf("resume=%+v %v", current, err)
			}
			// A still-publishing checkpoint occupies quota; rejection must not wait for
			// the export's source-operation lock to be released.
			ctx, cancel := context.WithTimeout(f.ctx, time.Second)
			defer cancel()
			if _, err := f.o.Pause(ctx, f.sb.ID, f.apiKey, sandboxcfg.CaptureRequest{Kind: types.CaptureSandbox, Checkpoint: true}); !errors.Is(err, api.ErrCheckpointLimit) {
				t.Fatalf("in-flight quota=%v", err)
			}
			select {
			case cause := <-publisher.canceled:
				t.Fatalf("Resume canceled checkpoint export: %v", cause)
			default:
			}
			publisher.Release()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if cp, err := f.o.st.Checkpoint(f.ctx, f.sb.ID); err != nil || cp != nil {
				t.Fatal("export did not consume retained checkpoint")
			}
			assertLocalResumeWon(t, f)
			if got, err := f.o.ListCheckpoints(f.ctx, f.apiKey, f.sb.ID); err != nil || got == nil || len(got) != 0 {
				t.Fatalf("consumed list=%+v %v", got, err)
			}
		})
	}
}

func retainExportFixture(t *testing.T, f exportResumeFixture) string {
	t.Helper()
	sb := cloneSandbox(f.sb)
	sb.State = types.StatePausing
	if err := f.o.st.Put(f.ctx, sb); err != nil {
		t.Fatal(err)
	}
	id := "retained-source"
	if ok, err := f.o.st.CommitPaused(f.ctx, sb.ID, sb.RunID, sb.ResumeSource, id); err != nil || !ok {
		t.Fatalf("retain=%v %v", ok, err)
	}
	return id
}

func TestRetainedCheckpointExportSelectsOldSourceInEveryLiveState(t *testing.T) {
	for _, state := range []types.State{types.StateRunning, types.StatePausing, types.StatePaused, types.StateStarting} {
		t.Run(string(state), func(t *testing.T) {
			f := newExportResumeFixture(t)
			id := retainExportFixture(t, f)
			current := cloneSandbox(f.sb)
			current.State = state
			current.ResumeSource = types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: "manifest://" + strings.Repeat("b", 64)}
			if state == types.StateStarting {
				current.LaunchMode = types.LaunchCold
			}
			if err := f.o.st.Put(f.ctx, current); err != nil {
				t.Fatal(err)
			}
			fail := errors.New("publication unavailable")
			f.o.artifactPublisher = func(_ context.Context, _ *types.Sandbox, source types.ResumeSource) (artifact.PublishReport, error) {
				if source != f.sb.ResumeSource {
					t.Errorf("export selected current source instead of capture: %+v", source)
				}
				return artifact.PublishReport{}, fail
			}
			if _, err := f.o.ExportSandbox(f.ctx, f.apiKey, f.sb.ID, true, false, id); !errors.Is(err, fail) {
				t.Fatalf("failure=%v", err)
			}
			if cp, err := f.o.st.Checkpoint(f.ctx, f.sb.ID); err != nil || cp == nil {
				t.Fatal("failed export consumed checkpoint")
			}
			f.o.artifactPublisher = func(_ context.Context, _ *types.Sandbox, source types.ResumeSource) (artifact.PublishReport, error) {
				return testPublicationReport(source.Kind, "manifest://"+strings.Repeat("c", 64)), nil
			}
			if _, err := f.o.ExportSandbox(f.ctx, f.apiKey, f.sb.ID, true, false, id); err != nil {
				t.Fatal(err)
			}
			if cp, err := f.o.st.Checkpoint(f.ctx, f.sb.ID); err != nil || cp != nil {
				t.Fatal("successful export did not consume checkpoint")
			}
			got, err := f.o.st.Get(f.ctx, f.sb.ID)
			if err != nil || got.State != state || got.ResumeSource != current.ResumeSource {
				t.Fatal("checkpoint export changed parent lifecycle")
			}
		})
	}
}
