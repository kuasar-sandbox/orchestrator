package orch

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/config"
	"github.com/kuasar-sandbox/orchestrator/internal/configsock"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

func TestMaintenancePersistsThroughRestartAndOnlyExplicitResumeReopens(t *testing.T) {
	ctx := t.Context()
	file := filepath.Join(t.TempDir(), "node.db")
	open := func() *Orchestrator {
		o := testOrchCfgAt(t, &config.Config{}, file)
		if err := o.RestoreMaintenance(ctx); err != nil {
			t.Fatal(err)
		}
		return o
	}
	o := open()
	check := func(target, want string, drained bool) {
		t.Helper()
		got, err := o.Maintenance(ctx, target)
		if err != nil || got.Phase != want || got.Drained != drained {
			t.Fatalf("%q: %+v %v", target, got, err)
		}
	}
	check("", "running", false)
	if _, err := o.Maintenance(ctx, "sealed"); !errors.Is(err, configsock.ErrMaintenanceConflict) {
		t.Fatalf("seal without drain: %v", err)
	}
	check("draining", "draining", true)
	if err := o.st.Close(); err != nil {
		t.Fatal(err)
	}
	o = open()
	check("", "draining", true)
	if _, err := o.Create(ctx, api.CreateReq{}); !errors.Is(err, api.ErrResourceUnavailable) {
		t.Fatal(err)
	}
	if _, err := o.RegisterBuild(ctx, "", api.RegisterSpec{}); !errors.Is(err, api.ErrResourceUnavailable) {
		t.Fatal(err)
	}
	if err := o.TriggerBuild(ctx, "", "", "", api.TriggerSpec{}, api.BuildAuth{}); !errors.Is(err, api.ErrResourceUnavailable) {
		t.Fatal(err)
	}
	check("sealed", "sealed", true)
	if err := o.st.Close(); err != nil {
		t.Fatal(err)
	}
	o = open()
	check("draining", "sealed", true)
	check("sealed", "sealed", true)
	if done, ok := o.BeginMaintenanceWrite(); ok {
		done()
		t.Fatal("accepted write after sealed restart")
	}
	check("running", "running", false)
	done, ok := o.BeginMaintenanceWrite()
	if !ok {
		t.Fatal("resume did not reopen writes")
	}
	done()
}

func TestMaintenanceAdmissionDuringPauseAndWake(t *testing.T) {
	o, sb, key, _, _, _ := newCheckpointPauseFixture(t, checkpointOrchestratorConfig(t, config.CheckpointLocal), "")
	ctx := t.Context()
	got, err := o.Maintenance(ctx, "draining")
	if err != nil || got.Drained || got.Sandboxes != 1 {
		t.Fatal(got, err)
	}
	if _, err = o.Maintenance(ctx, "sealed"); !errors.Is(err, configsock.ErrMaintenanceConflict) {
		t.Fatal(err)
	}
	if err := o.pauseSandbox(ctx, sb); err != nil {
		t.Fatal(err)
	}
	if _, err := o.Connect(ctx, sb.ID, key, "", api.ConnectOptions{}); !errors.Is(err, api.ErrResourceUnavailable) {
		t.Fatalf("paused connect %v", err)
	}
	o.OnWake(ctx, sb.ID)
	paused, err := o.st.Get(ctx, sb.ID)
	if err != nil || paused.State != types.StatePaused {
		t.Fatal(paused, err)
	}
	// An ordinary completed pause can keep its disk image across a restart.
	// Wait only for the asynchronous release, without dropping the Sandbox.
	deadline := time.Now().Add(3 * time.Second)
	for {
		status, err := o.Maintenance(ctx, "sealed")
		if err == nil && status.Phase == "sealed" && status.Drained {
			break
		}
		if !errors.Is(err, configsock.ErrMaintenanceConflict) || time.Now().After(deadline) {
			t.Fatal(status, err)
		}
		time.Sleep(time.Millisecond)
	}
}

// Check the shared admission counter while HTTP and detached writes race a seal.
func TestRaceMaintenanceSealFencesConcurrentMutationsAndAsynchronousWork(t *testing.T) {
	ctx := t.Context()
	o := testOrchCfg(t, &config.Config{})
	if _, err := o.Maintenance(ctx, "draining"); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	begun, release := make(chan struct{}), make(chan struct{})
	defer wg.Wait()
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	handler := configsock.GuardWrites(o, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			close(begun)
			<-release
		}
		w.WriteHeader(204)
	}))
	wg.Go(func() {
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/sandboxes/id/export", nil))
	})
	<-begun
	got, err := o.Maintenance(ctx, "sealed")
	if !errors.Is(err, configsock.ErrMaintenanceConflict) || got.Inflight != 1 || got.Phase != "draining" {
		t.Fatal(got, err)
	}
	finish, err := o.acceptedOps.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	unblock()
	wg.Wait()
	if _, err = o.Maintenance(ctx, "sealed"); !errors.Is(err, configsock.ErrMaintenanceConflict) {
		t.Fatal(err)
	}
	finish()
	if got, err = o.Maintenance(ctx, "sealed"); err != nil || !got.Drained || got.Phase != "sealed" {
		t.Fatal(got, err)
	}
	for method, want := range map[string]int{"DELETE": 503, "POST": 503, "PUT": 503, "GET": 204} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(method, "/sandboxes/id", nil))
		if w.Code != want {
			t.Fatalf("%s: HTTP %d", method, w.Code)
		}
	}
}

func TestMaintenanceRefusesNodeLinkOrUnavailableStorage(t *testing.T) {
	cfg := &config.Config{}
	o := testOrchCfg(t, cfg)
	ctx := t.Context()
	cfg.Cluster.NodeLink.Endpoint = "node-link:3000"
	if _, err := o.Maintenance(ctx, "draining"); !errors.Is(err, configsock.ErrMaintenanceConflict) {
		t.Fatal(err)
	}
	cfg.Cluster.NodeLink.Endpoint = ""
	if _, err := o.Maintenance(ctx, "draining"); err != nil {
		t.Fatal(err)
	}
	cfg.Cluster.NodeLink.Endpoint = "node-link:3000"
	if err := o.RestoreMaintenance(ctx); err == nil {
		t.Fatal("enabled node-link while drained")
	}
	cfg.Cluster.NodeLink.Endpoint = ""
	if err := o.st.Close(); err != nil {
		t.Fatal(err)
	}
	if status, err := o.Maintenance(ctx, "running"); err == nil || status.Drained || status.Phase != "draining" {
		t.Fatal(status, err)
	}
	if _, err := o.Create(ctx, api.CreateReq{}); !errors.Is(err, api.ErrResourceUnavailable) {
		t.Fatal(err)
	}
}
