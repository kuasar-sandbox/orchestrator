package orch

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"testing"
	"time"

	conductorextension "github.com/kuasar-sandbox/orchestrator/app/conductor/extension"
	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/config"
	"github.com/kuasar-sandbox/orchestrator/internal/nodepath"
	"github.com/kuasar-sandbox/orchestrator/internal/routesync"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

func callStandaloneTimeout(o *Orchestrator, ctx context.Context, method, id, key string, seconds int) error {
	switch method {
	case "Connect":
		_, err := o.Connect(ctx, id, key, "kmt1.opaque", api.ConnectOptions{TimeoutSec: seconds})
		return err
	case "ConnectWithMMDS":
		_, err := o.ConnectWithMMDS(ctx, id, key, "kmt1.opaque", api.ConnectOptions{TimeoutSec: seconds}, nil, nil)
		return err
	default:
		_, err := o.SetTimeout(ctx, id, key, seconds)
		return err
	}
}

func TestStandaloneTimeoutRejectsBeforeTargetPreparation(t *testing.T) {
	for _, method := range []string{"Connect", "ConnectWithMMDS", "SetTimeout"} {
		for _, seconds := range []int{-1, int(routesync.MaxConnectTimeoutSeconds + 1), math.MaxInt64} {
			t.Run(fmt.Sprintf("%s/%d", method, seconds), func(t *testing.T) {
				// No store, importer, launcher or lifecycle state is installed.
				// Invalid input must return before accessing any of them.
				var o Orchestrator
				if err := callStandaloneTimeout(&o, context.Background(), method, "missing", "key", seconds); !errors.Is(err, api.ErrBadRequest) {
					t.Fatalf("error=%v, want bad request before target preparation", err)
				}
			})
		}
	}
}

func TestStandaloneTimeoutRejectsWithoutLifecycleMutation(t *testing.T) {
	for _, state := range []types.State{types.StateRunning, types.StatePaused} {
		for _, method := range []string{"Connect", "ConnectWithMMDS", "SetTimeout"} {
			t.Run(string(state)+"/"+method, func(t *testing.T) {
				f := newResumeModeFixture(t, types.ResumeSourceSnapshot, true)
				f.sb.State, f.sb.DeadlineUnix = state, time.Now().Unix()+300
				if err := f.o.st.Put(f.ctx, f.sb); err != nil {
					t.Fatal(err)
				}
				f.o.cache(f.sb)
				before, err := f.o.st.Get(f.ctx, f.sb.ID)
				if err != nil {
					t.Fatal(err)
				}
				cached := cloneSandbox(f.o.lookup(f.sb.ID))
				events, unsubscribe := f.o.Subscribe()
				defer unsubscribe()
				for _, seconds := range []int{-1, int(routesync.MaxConnectTimeoutSeconds + 1), math.MaxInt64} {
					if err := callStandaloneTimeout(f.o, f.ctx, method, f.sb.ID, f.apiKey, seconds); !errors.Is(err, api.ErrBadRequest) {
						t.Fatalf("timeout=%d: error=%v", seconds, err)
					}
					after, err := f.o.st.Get(f.ctx, f.sb.ID)
					if err != nil || !reflect.DeepEqual(after, before) || !reflect.DeepEqual(f.o.lookup(f.sb.ID), cached) {
						t.Fatalf("timeout=%d changed stored/cached sandbox: get error=%v", seconds, err)
					}
					if _, found := f.o.launches.Lookup(f.sb.ID); found || f.launcher.starts.Load() != 0 {
						t.Fatalf("timeout=%d scheduled resume", seconds)
					}
				}
				select {
				case event := <-events:
					t.Fatalf("rejected timeout published route event %+v", event)
				default:
				}
				if state == types.StatePaused {
					// A rejected timeout must not pin the previous deadline.
					if ok, err := f.o.st.ClearPausedRunDir(f.ctx, f.sb.ID, before.RunDir, before.EnvdUDS, before.CiUDS); err != nil || !ok {
						t.Fatalf("clear paused paths = %v, %v", ok, err)
					}
					fallback := before.DeadlineUnix + 600
					deadline, ok, err := f.o.st.BeginResume(f.ctx, f.sb.ID, nil, fallback, types.LaunchMemory, before.RunDir, "", "")
					if err != nil || !ok || deadline != fallback {
						t.Fatalf("retry deadline = %d, ok=%v, err=%v, want %d", deadline, ok, err, fallback)
					}
				}
			})
		}
	}
}

func TestStandaloneTimeoutPreservesZeroAndAcceptsMaximum(t *testing.T) {
	for _, method := range []string{"Connect", "ConnectWithMMDS", "SetTimeout"} {
		for _, seconds := range []int{0, 37, int(routesync.MaxConnectTimeoutSeconds)} {
			t.Run(fmt.Sprintf("%s/%d", method, seconds), func(t *testing.T) {
				f := newResumeModeFixture(t, types.ResumeSourceSnapshot, true)
				f.sb.State, f.sb.DeadlineUnix = types.StateRunning, time.Now().Unix()+300
				if err := f.o.st.Put(f.ctx, f.sb); err != nil {
					t.Fatal(err)
				}
				f.o.cache(f.sb)
				before := time.Now().Unix()
				if err := callStandaloneTimeout(f.o, f.ctx, method, f.sb.ID, f.apiKey, seconds); err != nil {
					t.Fatal(err)
				}
				stored, err := f.o.st.Get(f.ctx, f.sb.ID)
				if err != nil || stored == nil || stored.State != types.StateRunning {
					t.Fatalf("stored sandbox=%+v, error=%v", stored, err)
				}
				if method != "SetTimeout" && (seconds == 0 || seconds == 37) {
					if stored.DeadlineUnix != f.sb.DeadlineUnix {
						t.Fatalf("non-extending Connect changed deadline to %d", stored.DeadlineUnix)
					}
				} else if stored.DeadlineUnix < before+int64(seconds) || stored.DeadlineUnix > time.Now().Unix()+int64(seconds) {
					t.Fatalf("deadline=%d outside requested %d-second window", stored.DeadlineUnix, seconds)
				}
				if cached := f.o.lookup(f.sb.ID); cached == nil || cached.DeadlineUnix != stored.DeadlineUnix || f.launcher.starts.Load() != 0 {
					t.Fatal("valid timeout lost cache consistency or restarted a running sandbox")
				}
			})
		}
	}
}

func TestCreateTimeoutRejectsOverflowBeforePreparation(t *testing.T) {
	for _, seconds := range []int{int(routesync.MaxConnectTimeoutSeconds + 1), math.MaxInt64} {
		t.Run(fmt.Sprint(seconds), func(t *testing.T) {
			var o Orchestrator
			if _, err := o.Create(context.Background(), api.CreateReq{TimeoutSec: seconds}); !errors.Is(err, api.ErrBadRequest) {
				t.Fatalf("Create error=%v", err)
			}
			if _, _, err := o.acceptSandboxCreate(context.Background(), sandboxCreateSpec{TimeoutSeconds: seconds}); !errors.Is(err, api.ErrBadRequest) {
				t.Fatalf("final Create admission error=%v", err)
			}
			cfg := &config.Config{}
			cfg.Sandbox.TimeoutSec = seconds
			o.cfg = cfg
			for _, requested := range []int{0, -1} {
				if _, err := o.Create(context.Background(), api.CreateReq{TimeoutSec: requested}); !errors.Is(err, api.ErrBadRequest) {
					t.Fatalf("Create default timeout error=%v", err)
				}
			}
		})
	}
}

func TestCreateTimeoutPreservesDefaultAndMaximumAtHook(t *testing.T) {
	for _, seconds := range []int{-1, 0, 37, int(routesync.MaxConnectTimeoutSeconds)} {
		t.Run(fmt.Sprint(seconds), func(t *testing.T) {
			cfg := &config.Config{}
			cfg.Sandbox.TimeoutSec = 47
			o := testOrchCfg(t, cfg)
			request := createRequestFixture(t, o, "8")
			request.TimeoutSec = seconds
			want := seconds
			if want <= 0 {
				want = 47
			}
			called := false
			o.SetExtensionHooks(sandboxHookFunc(func(_ context.Context, operation *conductorextension.SandboxOperation) error {
				called = true
				if operation.Create.TimeoutSeconds != want {
					t.Fatalf("effective timeout=%d, want %d", operation.Create.TimeoutSeconds, want)
				}
				return conductorextension.ErrRejected
			}), nil)
			if _, err := o.Create(context.Background(), request); !called || !errors.Is(err, conductorextension.ErrRejected) {
				t.Fatalf("valid timeout did not reach Hook: called=%t, error=%v", called, err)
			}
		})
	}
}

func TestCreateTimeoutRejectsOverflowFromHookWithoutSideEffects(t *testing.T) {
	for _, seconds := range []int{int(routesync.MaxConnectTimeoutSeconds + 1), math.MaxInt64} {
		t.Run(fmt.Sprint(seconds), func(t *testing.T) {
			cfg := &config.Config{}
			lc := &countingLauncher{}
			o, ctx := newAsyncConnectTestOrchestrator(t, cfg, lc)
			vs := &checkpointVS{}
			o.vs = vs
			request := createRequestFixture(t, o, "8")
			var id string
			o.SetExtensionHooks(sandboxHookFunc(func(_ context.Context, operation *conductorextension.SandboxOperation) error {
				id = operation.SandboxID
				operation.Create.TimeoutSeconds = seconds
				return nil
			}), nil)
			events, unsubscribe := o.Subscribe()
			defer unsubscribe()
			if created, err := o.Create(ctx, request); created != nil || !errors.Is(err, api.ErrBadRequest) || id == "" {
				t.Fatalf("Create=%+v, error=%v, Hook target=%q", created, err, id)
			}
			stored, err := o.st.Get(ctx, id)
			if err != nil || stored != nil || o.lookup(id) != nil {
				t.Fatalf("rejected Create stored/cached state: row=%+v, error=%v", stored, err)
			}
			if _, found := o.launches.Lookup(id); found || lc.starts.Load() != 0 || vs.attaches.Load() != 0 {
				t.Fatal("rejected Create claimed a launch or acquired host resources")
			}
			for _, path := range []string{nodepath.SandboxRunDir(cfg.Paths.RunRoot, id), nodepath.SandboxBaseDir(cfg.Paths.BaseRoot, id)} {
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					t.Fatalf("rejected Create materialized %s: %v", path, err)
				}
			}
			select {
			case event := <-events:
				t.Fatalf("rejected Create published route event %+v", event)
			default:
			}
		})
	}
}
