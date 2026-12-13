package orch

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/config"
	"github.com/kuasar-sandbox/orchestrator/internal/routesync"
	"github.com/kuasar-sandbox/orchestrator/internal/sandboxcfg"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

type adoptedPortVS struct {
	*blockedRestoreVS
	allowDetach chan struct{}
}

func (v *adoptedPortVS) Detach(ctx context.Context, port string) error {
	if err := v.blockedRestoreVS.Detach(ctx, port); err != nil {
		return err
	}
	if port == "foreign-port" {
		select {
		case <-v.allowDetach:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func createRollbackRestore(t *testing.T, ctx context.Context, o *Orchestrator) (*types.Sandbox, string) {
	t.Helper()
	req := createRequestFixture(t, o, "4")
	req.TemplateID = types.TemplateID{
		Profile: types.ProfileBare, Kind: types.KindSnp, Ref: "manifest://" + strings.Repeat("4", 64),
	}.String()
	sb, err := o.Create(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	return sb, req.APIKey
}

func TestLaunchRollbackSerializesAdoptedNetworkWithKill(t *testing.T) {
	o, ctx := newAsyncConnectTestOrchestrator(t, &config.Config{}, &countingLauncher{})
	vs := &adoptedPortVS{blockedRestoreVS: newBlockedRestoreVS(), allowDetach: make(chan struct{})}
	o.vs = vs
	allowAttach := sync.OnceFunc(func() { close(vs.release) })
	allowDetach := sync.OnceFunc(func() { close(vs.allowDetach) })
	defer allowAttach()
	defer allowDetach()
	sb, key := createRollbackRestore(t, ctx, o)
	select {
	case <-vs.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("restore did not reach Attach")
	}
	// Force the restore worker to adopt a competing assignment for the same run.
	bound := waitForSandbox(t, o, ctx, sb.ID, func(s *types.Sandbox) bool { return s.RunID != "" }, "runner binding")
	foreign := store.StartingResources{VswitchPort: "foreign-port", FloatingIP: "192.0.2.99", InnerIP: "169.254.1.1/31", PortMAC: "02:00:00:00:00:99"}
	if ok, err := o.st.SetStartingResourcesForRun(ctx, sb.ID, bound.RunID, foreign); err != nil || !ok {
		t.Fatalf("install competing assignment = %t, %v", ok, err)
	}
	allowAttach()
	for _, want := range []string{"restore-worker-port", foreign.VswitchPort} {
		select {
		case got := <-vs.detached:
			if got != want {
				t.Fatalf("Detach(%q), want %q", got, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("missing Detach(%q)", want)
		}
	}

	// Kill must wait for the adopted network clear before reading the row
	// used by BeginSandboxDelete. Observe the waiter instead of sleeping.
	kill := make(chan error, 1)
	go func() { kill <- killDuringRollback(ctx, o, sb.ID, key) }()
	deadline := time.After(2 * time.Second)
	for {
		o.lifecycle.mu.Lock()
		lock := o.lifecycle.locks[sb.ID]
		waiting := lock != nil && lock.refs >= 2
		o.lifecycle.mu.Unlock()
		if waiting {
			break
		}
		select {
		case err := <-kill:
			t.Fatalf("Kill crossed the adopted port clear: %v", err)
		case <-deadline:
			t.Fatal("Kill never queued behind the adopted port clear")
		case <-time.After(time.Millisecond):
		}
	}
	allowDetach()
	requireRollbackKill(t, kill)
	waitForSandboxAbsent(t, o, ctx, sb.ID, "delete after adopted network cleanup")
	if got := vs.detaches.Load(); got != 2 {
		t.Fatalf("Detach calls = %d, want one per port", got)
	}
}

func TestLaunchRollbackAllowsPortReuseAndKillBeforeRunDirRemoval(t *testing.T) {
	// Exit after committing the network assignment but before reporting ready.
	o, ctx := newAsyncConnectTestOrchestrator(t, &config.Config{}, &countingLauncher{readinessWire: []byte{}})
	vs := &trackedRestoreVS{}
	o.vs = vs
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	block := sync.OnceFunc(func() {
		close(entered)
		<-release
	})
	o.removeSandboxRunDir = func(path string) error {
		block()
		return os.RemoveAll(path)
	}
	events, stopEvents := o.Subscribe()
	defer stopEvents()
	sb, key := createRollbackRestore(t, ctx, o)
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("rollback did not reach RunDir removal")
	}
	row, err := o.st.Get(ctx, sb.ID)
	if err != nil || row == nil || row.State != types.StateStarting || row.RunID == "" || row.RunDir == "" ||
		row.VswitchPort != "" || row.FloatingIP != "" || row.InnerIP != "" || row.PortMAC != "" {
		t.Fatalf("ownership during directory cleanup = %+v, %v", row, err)
	}
	if got := vs.detaches.Load(); got != 1 {
		t.Fatalf("Detach calls before directory cleanup = %d, want 1", got)
	}
	if cached := o.lookup(sb.ID); cached == nil || cached.VswitchPort != "" || cached.FloatingIP != "" {
		t.Fatal("cache still exposes the detached port")
	}
	var assigned, cleared bool
	for len(events) != 0 {
		event := <-events
		if event.Kind == routesync.TypeUpsert && event.Route.SandboxID == sb.ID && event.Route.State == routesync.StateStarting {
			cleared = assigned && event.Route.FloatingIP == ""
			assigned = assigned || event.Route.FloatingIP != ""
		}
	}
	if !cleared {
		t.Fatal("starting route did not withdraw the assigned IP before directory removal")
	}
	// The stub allocates the same port again. Neither the old rollback nor
	// the delete finalizer may detach the new assignment.
	kill := make(chan error, 1)
	go func() {
		if _, err := o.attachNetwork(ctx, sandboxcfg.NetworkSpec{InnerIP: "169.254.1.1/31"}); err != nil {
			kill <- err
			return
		}
		kill <- killDuringRollback(ctx, o, sb.ID, key)
	}()
	requireRollbackKill(t, kill)
	if got := vs.attaches.Load(); got != 2 {
		t.Fatalf("Attach calls = %d, want the original assignment and its reuse", got)
	}
	unblock()
	waitForSandboxAbsent(t, o, ctx, sb.ID, "delete after RunDir cleanup")
	if got := vs.detaches.Load(); got != 1 {
		t.Fatalf("Detach calls after port reuse = %d, want 1", got)
	}
}

func killDuringRollback(ctx context.Context, o *Orchestrator, id, key string) error {
	ok, err := o.Kill(ctx, id, key)
	if err == nil && !ok {
		return errors.New("delete was not accepted")
	}
	return err
}

func requireRollbackKill(t *testing.T, result <-chan error) {
	t.Helper()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("request during rollback: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("request blocked on rollback cleanup")
	}
}
