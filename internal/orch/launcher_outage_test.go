package orch

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/config"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

type interruptedLauncher struct {
	*runPoolTestLauncher
	online atomic.Bool
}

func (l *interruptedLauncher) ConnectionReady() bool { return l.online.Load() }
func (l *interruptedLauncher) EnsureConnected(context.Context) error {
	if !l.online.Load() {
		return errors.New("systemd unavailable")
	}
	return nil
}

func TestPoolManagerOutageDoesNotAllocateReplacements(t *testing.T) {
	root := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		lc := &interruptedLauncher{runPoolTestLauncher: newRunPoolTestLauncher()}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		p := newRunPool(runKindSandbox, 1, time.Second, root, lc, testRunUnit, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err := p.Start(ctx); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 5; i++ {
			if _, err := p.Assign(ctx, "offline", func(string) error { t.Error("committed during outage"); return nil }); err == nil {
				t.Fatal("unavailable manager accepted assignment")
			}
			time.Sleep(time.Second)
		}
		if len(lc.started) != 0 || len(lc.stopped) != 0 {
			t.Fatal("allocated a unit while disconnected")
		}
		lc.online.Store(true)
		time.Sleep(300 * time.Millisecond)
		synctest.Wait()
		if len(lc.started) != 1 {
			t.Fatalf("expected exactly one refill, got %d", len(lc.started))
		}
	})
}

func TestPoolOutageRetainsFailedStartUntilRetirement(t *testing.T) {
	root := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		lc := &interruptedLauncher{runPoolTestLauncher: newRunPoolTestLauncher()}
		lc.online.Store(true)
		lc.startFn = func(_ context.Context, unit string) error {
			lc.started <- unit
			lc.online.Store(false)
			return errors.New("manager lost during start")
		}
		lc.stopFn = func(ctx context.Context, unit string) error {
			lc.stopped <- unit
			return lc.EnsureConnected(ctx)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		p := newRunPool(runKindBuild, 0, time.Second, root, lc, testRunUnit, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err := p.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := p.Assign(ctx, "offline", func(string) error { return nil }); err == nil {
			t.Fatal("failed start accepted")
		}
		time.Sleep(20 * time.Second)
		synctest.Wait()
		if len(lc.started) != 1 || len(lc.stopped) != 1 || len(lc.reset) != 0 {
			t.Fatal("failed start was retried or forgotten during outage")
		}
		unit := <-lc.started
		if <-lc.stopped != unit {
			t.Fatal("retired wrong unit")
		}
		lc.online.Store(true)
		time.Sleep(300 * time.Millisecond)
		synctest.Wait()
		if len(lc.stopped) != 1 || <-lc.stopped != unit || len(lc.reset) != 1 || <-lc.reset != unit {
			t.Fatal("failed start did not retire after recovery")
		}
	})
}

func TestLauncherOutageBeforeAcceptance(t *testing.T) {
	lc := &interruptedLauncher{runPoolTestLauncher: newRunPoolTestLauncher()}
	t.Run("create", func(t *testing.T) {
		o, ctx := newAsyncConnectTestOrchestrator(t, &config.Config{}, &countingLauncher{})
		o.lc = lc
		if got, err := o.Create(ctx, createRequestFixture(t, o, "f")); got != nil || !errors.Is(err, api.ErrResourceUnavailable) {
			t.Fatalf("create accepted=%v, err=%v", got != nil, err)
		}
	})
	t.Run("resume", func(t *testing.T) {
		f := newResumeModeFixture(t, types.ResumeSourceSandbox, true)
		f.o.lc = lc
		if got, err := f.o.Connect(f.ctx, f.sb.ID, f.apiKey, "", api.ConnectOptions{}); got != nil || !errors.Is(err, api.ErrResourceUnavailable) {
			t.Fatalf("resume accepted=%v, err=%v", got != nil, err)
		}
		stored, err := f.o.st.Get(f.ctx, f.sb.ID)
		if err != nil || stored == nil || stored.State != types.StatePaused {
			t.Fatalf("paused sandbox changed, err=%v", err)
		}
	})
	t.Run("build", func(t *testing.T) {
		o := testOrch(t)
		o.lc = lc
		key, _, _ := allowlistedBuildIdentity(t, o)
		b, err := o.RegisterBuild(t.Context(), key, api.RegisterSpec{Profile: types.ProfileBare, Resources: testBuildResources()})
		if err != nil {
			t.Fatal(err)
		}
		trigger := func() error {
			return o.TriggerBuild(t.Context(), key, b.TemplateID, b.BuildID, api.TriggerSpec{FromImage: "registry.test/base:latest"}, api.BuildAuth{})
		}
		if err := trigger(); !errors.Is(err, api.ErrResourceUnavailable) {
			t.Fatalf("trigger error=%v", err)
		}
		lc.online.Store(true)
		if err := trigger(); err != nil {
			t.Fatalf("retry after reconnection: %v", err)
		}
	})
}
