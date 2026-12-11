package orch

import (
	"context"
	"errors"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"os"
	"path/filepath"
	"testing"
)

func TestUncommittedCaptureHasNoObjectAndUsesOrdinaryRunEnd(t *testing.T) {
	f, owner := unstartedCaptureFixture(t)
	dir := filepath.Join(f.sb.BaseDir, "checkpoint")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	preparation, err := memorycheckpoint.LockPreparation(dir, owner.RetirementCheckpointID)
	if err != nil {
		t.Fatal(err)
	}
	defer preparation.Close()
	if err := f.o.reconcileRetiredRun(context.Background(), owner); !retirementIsPending(err) {
		t.Fatalf("active preparation: %v", err)
	}
	assertUnstartedCapturePending(t, f, owner)
	if r, err := memorycheckpoint.ReadRecord(dir, owner.RetirementCheckpointID); !errors.Is(err, os.ErrNotExist) || r != nil {
		t.Fatalf("uncommitted object published: %+v %v", r, err)
	}
	preparation.Close()
	f.lc.mu.Lock()
	f.lc.state = "inactive"
	f.lc.mu.Unlock()
	if err := f.o.reconcileRetiredRun(context.Background(), owner); err != nil {
		t.Fatal(err)
	}
	drainRunEnds(t, f.o)
	assertUnstartedCaptureDead(t, f, owner)
}
func TestCommittedUnretiredCaptureDeathKeepsFencedCleanupBoundary(t *testing.T) {
	f, owner := unstartedCaptureFixture(t)
	capture := owner
	capture.MemoryID, capture.MemoryEpoch = "committed-memory", 1
	p := startCheckpointHolder(t, f, capture, false)
	before := p.record(t)
	p.kill(t)
	if err := f.o.reconcileRetiredRun(context.Background(), owner); !errors.Is(err, errCaptureOutcomePending) {
		t.Fatalf("unconfirmed retirement changed: %v", err)
	}
	assertUnstartedCapturePending(t, f, owner)
	after := p.record(t)
	if after.RuntimeRetired || after.RAMReleased || after.Deleted || after.FileReady || after.SnapshotRef != before.SnapshotRef {
		t.Fatalf("recovery invented facts: %+v", after)
	}
	current, err := f.o.st.Get(context.Background(), f.sb.ID)
	if err != nil || current.State != types.StatePausing || current.ResumeSource != f.sb.ResumeSource {
		t.Fatalf("unconfirmed runtime changed source: %+v %v", current, err)
	}
}
