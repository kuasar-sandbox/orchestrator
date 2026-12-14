package orch

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/routesync"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

func connectRunningDeadline(ctx context.Context, o *Orchestrator, sb *types.Sandbox, key, entry string, seconds int) (*types.Sandbox, error) {
	options := api.ConnectOptions{TimeoutSec: seconds}
	switch entry {
	case "direct":
		return o.Connect(ctx, sb.ID, key, "", options)
	case "mmds":
		return o.ConnectWithMMDS(ctx, sb.ID, key, "", options, nil, nil)
	default:
		fingerprint, err := store.APISecretHash(sb.APISecret)
		if err != nil {
			return nil, err
		}
		ack := o.HandleCommand(ctx, &routesync.Command{
			CmdID: fmt.Sprintf("deadline-%d", seconds), Kind: routesync.CmdConnect,
			SID: sb.ID, Profile: string(sb.Profile), APISecretFingerprint: fingerprint,
			TimeoutSeconds: seconds,
			Cluster: &routesync.ClusterSandboxContext{
				Group: sb.Cluster.Group, RouteKey: sb.Cluster.RouteKey, StableID: sb.StableID(),
			},
		})
		if ack.Status != routesync.AckAccepted || ack.Connect == nil {
			return nil, fmt.Errorf("cluster connect rejected: %s", ack.Reason)
		}
		return nil, nil
	}
}

func TestRunningConnectPreservesOrExtendsDeadline(t *testing.T) {
	for _, entry := range []string{"direct", "mmds", "cluster"} {
		for _, tc := range []struct {
			name           string
			initialSeconds int64
			timeout        int
			extend         bool
		}{
			{"preserve_longer", 86400, 300, false},
			{"preserve_unlimited", 0, 300, false},
			{"preserve_without_timeout", 3600, 0, false},
			{"extend", 30, 300, true},
		} {
			t.Run(entry+"/"+tc.name, func(t *testing.T) {
				f := newResumeModeFixture(t, types.ResumeSourceSnapshot, true)
				f.sb.State = types.StateRunning
				f.sb.DeadlineUnix = 0
				if tc.initialSeconds != 0 {
					f.sb.DeadlineUnix = time.Now().Unix() + tc.initialSeconds
				}
				if entry == "cluster" {
					// Cluster identity is immutable once the row is inserted.
					if err := f.o.st.Delete(f.ctx, f.sb.ID); err != nil {
						t.Fatal(err)
					}
					f.sb.Cluster = &types.ClusterSandboxContext{Group: "/deadline", RouteKey: "running"}
					f.sb.StableIDValue = "stable-deadline"
					materializeTestSandboxCredentials(t, f.sb)
				}
				if err := f.o.st.Put(f.ctx, f.sb); err != nil {
					t.Fatal(err)
				}
				f.o.cache(f.sb)
				before := time.Now().Unix()
				got, err := connectRunningDeadline(f.ctx, f.o, f.sb, f.apiKey, entry, tc.timeout)
				if err != nil {
					t.Fatal(err)
				}
				stored, err := f.o.st.Get(f.ctx, f.sb.ID)
				if err != nil || stored == nil {
					t.Fatalf("stored=%+v err=%v", stored, err)
				}
				if !tc.extend && stored.DeadlineUnix != f.sb.DeadlineUnix {
					t.Fatalf("deadline=%d, want preserved %d", stored.DeadlineUnix, f.sb.DeadlineUnix)
				}
				if tc.extend && (stored.DeadlineUnix < before+int64(tc.timeout) || stored.DeadlineUnix > time.Now().Unix()+int64(tc.timeout)) {
					t.Fatalf("deadline=%d, want requested extension", stored.DeadlineUnix)
				}
				if got != nil && got.DeadlineUnix != stored.DeadlineUnix {
					t.Fatal("Connect returned stale deadline")
				}
				cached := f.o.lookup(f.sb.ID)
				if cached == nil || cached.DeadlineUnix != stored.DeadlineUnix || cached.State != types.StateRunning || f.launcher.starts.Load() != 0 {
					t.Fatal("Connect changed state or lost cache consistency")
				}
			})
		}
	}
}

func TestConcurrentRunningConnectKeepsLongestDeadline(t *testing.T) {
	for _, entry := range []string{"direct", "cluster"} {
		t.Run(entry, func(t *testing.T) {
			f := newResumeModeFixture(t, types.ResumeSourceSnapshot, true)
			f.sb.State, f.sb.DeadlineUnix = types.StateRunning, time.Now().Unix()+1
			if entry == "cluster" {
				if err := f.o.st.Delete(f.ctx, f.sb.ID); err != nil {
					t.Fatal(err)
				}
				f.sb.Cluster = &types.ClusterSandboxContext{Group: "/deadline", RouteKey: "concurrent"}
				f.sb.StableIDValue = "stable-concurrent"
				materializeTestSandboxCredentials(t, f.sb)
			}
			if err := f.o.st.Put(f.ctx, f.sb); err != nil {
				t.Fatal(err)
			}
			f.o.cache(f.sb)
			before := time.Now().Unix()
			start := make(chan struct{})
			results := make(chan error, 8)
			for _, seconds := range []int{300, 7200, 37, 3600, 900, 7200, 60, 1800} {
				go func(seconds int) {
					<-start
					_, err := connectRunningDeadline(f.ctx, f.o, f.sb, f.apiKey, entry, seconds)
					results <- err
				}(seconds)
			}
			close(start)
			for range 8 {
				if err := <-results; err != nil {
					t.Error(err)
				}
			}
			stored, err := f.o.st.Get(f.ctx, f.sb.ID)
			if err != nil || stored == nil {
				t.Fatalf("stored=%+v err=%v", stored, err)
			}
			if stored.DeadlineUnix < before+7200 || stored.DeadlineUnix > time.Now().Unix()+7200 {
				t.Fatalf("deadline=%d, want longest concurrent request", stored.DeadlineUnix)
			}
			cached := f.o.lookup(f.sb.ID)
			if cached == nil || cached.DeadlineUnix != stored.DeadlineUnix || f.launcher.starts.Load() != 0 {
				t.Fatal("concurrent Connect lost cache consistency or launched a runner")
			}
		})
	}
}
