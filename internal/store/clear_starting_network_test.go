package store

import (
	"context"
	"testing"

	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

func TestClearStartingNetwork(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()

	newStarting := func(id string, candidate int) *types.Sandbox {
		sb := sandboxInsertFixture(id, candidate)
		sb.State = types.StateStarting
		sb.LaunchMode = types.LaunchImage
		sb.ResumeSource = types.ResumeSource{}
		return sb
	}

	t.Run("clears network fields on exact starting row", func(t *testing.T) {
		sb := newStarting("clr-net-1", 0)
		if err := s.InsertSandbox(ctx, sb); err != nil {
			t.Fatal(err)
		}
		changed, err := s.ClearStartingNetwork(ctx, sb.ID, sb.RunID, sb.VswitchPort)
		if err != nil || !changed {
			t.Fatalf("clear starting network = %v, %v; want true, nil", changed, err)
		}
		got, err := s.Get(ctx, sb.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.FloatingIP != "" || got.VswitchPort != "" || got.InnerIP != "" || got.PortMAC != "" {
			t.Fatalf("network fields = %q/%q/%q/%q; want empty", got.FloatingIP, got.VswitchPort, got.InnerIP, got.PortMAC)
		}
		if got.RunID != sb.RunID || got.RunDir != sb.RunDir || got.State != types.StateStarting {
			t.Fatalf("non-network fields changed: runID=%q runDir=%q state=%q", got.RunID, got.RunDir, got.State)
		}
	})

	t.Run("wrong run_id does not clear", func(t *testing.T) {
		sb := newStarting("clr-net-2", 1)
		if err := s.InsertSandbox(ctx, sb); err != nil {
			t.Fatal(err)
		}
		changed, err := s.ClearStartingNetwork(ctx, sb.ID, "run-wrong", sb.VswitchPort)
		if err != nil || changed {
			t.Fatalf("wrong run_id = %v, %v; want false, nil", changed, err)
		}
		got, err := s.Get(ctx, sb.ID)
		if err != nil || got == nil {
			t.Fatalf("read starting sandbox: %v", err)
		}
		if got.VswitchPort != sb.VswitchPort {
			t.Fatalf("port = %q; want %q (not cleared)", got.VswitchPort, sb.VswitchPort)
		}
	})

	t.Run("wrong port does not clear", func(t *testing.T) {
		sb := newStarting("clr-net-3", 2)
		if err := s.InsertSandbox(ctx, sb); err != nil {
			t.Fatal(err)
		}
		changed, err := s.ClearStartingNetwork(ctx, sb.ID, sb.RunID, "port-wrong")
		if err != nil || changed {
			t.Fatalf("wrong port = %v, %v; want false, nil", changed, err)
		}
	})

	t.Run("running owner does not match", func(t *testing.T) {
		sb := sandboxInsertFixture("clr-net-4", 3)
		if err := s.InsertSandbox(ctx, sb); err != nil {
			t.Fatal(err)
		}
		if changed, err := s.ClearStartingNetwork(ctx, sb.ID, sb.RunID, sb.VswitchPort); err != nil || changed {
			t.Fatalf("running owner: changed=%v err=%v", changed, err)
		}
	})

	t.Run("empty port rejected", func(t *testing.T) {
		_, err := s.ClearStartingNetwork(ctx, "any", "any", "")
		if err == nil {
			t.Fatal("empty port should be rejected")
		}
	})
}
