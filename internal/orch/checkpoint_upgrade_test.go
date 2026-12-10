package orch

import (
	"context"
	"errors"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"testing"
)

func TestMatchedUpgradeRejectsActiveContentWithoutResourceLease(t *testing.T) {
	f := pendingPauseFixture(t)
	stopRetirementWorkers(t, f.o)
	m := retiredTestOwnership(t, f)
	w := testCaptureRecord(t, f, m)
	if err := f.o.ReconcileSandboxes(context.Background()); !errors.Is(err, memorycheckpoint.ErrLegacyActive) {
		t.Fatalf("old responsibility adopted: %v", err)
	}
	if _, stops := f.lc.stopSnapshot(); stops != 0 {
		t.Fatal("upgrade killed an old source")
	}
	if err := w.Update(func(r *memorycheckpoint.CaptureRecord) {
		r.FileReady, r.RAMReleased, r.PayloadRef = true, true, "payload.memory"
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.o.requireDrainedCheckpointUpgrade(context.Background()); err != nil {
		t.Fatal(err)
	}
}
