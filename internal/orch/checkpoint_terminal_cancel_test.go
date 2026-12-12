package orch

import (
	"context"
	"errors"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestTerminalDeleteSeparatesContentCleanupFromResourceSettlement(t *testing.T) {
	f := pendingPauseFixture(t)
	stopRetirementWorkers(t, f.o)
	m := retiredTestOwnership(t, f)
	p := startCheckpointHolder(t, f, m, true)
	beginDeletingForTest(t, f)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := f.o.finalizeSandboxDeleteOnce(ctx, f.sb.ID); err == nil {
		t.Fatal("physical R cleanup was not yet confirmed")
	}
	r, err := p.accounts.objects.Read(m.MemoryID)
	if err != nil || !r.Deleted || r.Complete {
		t.Fatalf("authorized content cleanup: %+v %v", r, err)
	}
	if err := p.wait(); err != nil {
		t.Fatal(err)
	}
	if _, err := p.accounts.state.EndClient(p.accounts.child.ClientID); err != nil {
		t.Fatal(err)
	}
	if p.accounts.state.ResourceSnapshot().Reserved.MemoryBytes != 256<<20 {
		t.Fatal("content deletion settled Q before R")
	}
	if _, err := p.accounts.state.EndClient(p.accounts.runtime.ClientID); err != nil {
		t.Fatal(err)
	}
	if err := f.o.finalizeSandboxDeleteOnce(ctx, f.sb.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(f.sb.BaseDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("BaseDir remains: %v", err)
	}
	if a, ok, err := p.accounts.state.ClientAccount(f.sb.ID, p.accounts.child.ClientID); err != nil || !ok || a.Memory != 0 {
		t.Fatalf("account lost with content: %+v %v", a, err)
	}
}
func TestTerminalDeleteWaitsForUnifiedReaderBeforeCancelingTask(t *testing.T) {
	f := pendingPauseFixture(t)
	stopRetirementWorkers(t, f.o)
	m := retiredTestOwnership(t, f)
	p := startCheckpointHolder(t, f, m, true)
	reader := p.open(t)
	assertHolderBytes(t, reader)
	beginDeletingForTest(t, f)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := f.o.finalizeSandboxDeleteOnce(ctx, f.sb.ID); err == nil {
		t.Fatal("hard delete ignored open reader")
	}
	r, err := p.accounts.objects.Read(m.MemoryID)
	if err != nil || r.Deleted || r.Deleting {
		t.Fatalf("reader protection was revoked: %+v %v", r, err)
	}
	assertHolderBytes(t, reader)
	reader.Close()
	for {
		err = f.o.finalizeSandboxDeleteOnce(ctx, f.sb.ID)
		r, readErr := p.accounts.objects.Read(m.MemoryID)
		if readErr == nil && r.Deleted {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("content cleanup did not resume: %v %v", err, readErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := p.wait(); err != nil {
		t.Fatal(err)
	}
	if _, err := p.accounts.state.EndClient(p.accounts.child.ClientID); err != nil {
		t.Fatal(err)
	}
	if _, err := p.accounts.state.EndClient(p.accounts.runtime.ClientID); err != nil {
		t.Fatal(err)
	}
	if err := f.o.finalizeSandboxDeleteOnce(ctx, f.sb.ID); err != nil {
		t.Fatal(err)
	}
}
func TestTerminalDeleteHonorsCheckpointPublicationFence(t *testing.T) {
	f := pendingPauseFixture(t)
	stopRetirementWorkers(t, f.o)
	m := retiredTestOwnership(t, f)
	a := newRetirementAccounts(t, f, m)
	a.split(t, m)
	beginDeletingForTest(t, f)
	sb, err := f.o.st.Get(context.Background(), f.sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(sb.BaseDir, "checkpoint")
	fence, err := artifact.LockCheckpointSources(context.Background(), dir)
	if err != nil {
		t.Fatal(err)
	}
	defer fence.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	ctx, release, err := f.o.trySourceOperation(ctx, sb)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if err := f.o.discardRetiredMemoryForDelete(ctx, sb); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("terminal cancellation passed publisher fence: %v", err)
	}
	record, err := f.o.readRunCapture(context.Background(), m)
	if err != nil || record == nil || record.Deleted {
		t.Fatalf("fenced source was revoked: %v", err)
	}
	if _, stops := f.lc.stopSnapshot(); stops != 0 {
		t.Fatal("fenced publisher's unit was stopped")
	}
}

// A pending Holder can pin a completed parent in the same directory. Terminal
// cleanup must cancel its unreferenced task before waiting for that directory.
func TestTerminalDeleteCancelsHolderBeforeWaitingForItsParentPin(t *testing.T) {
	f := pendingPauseFixture(t)
	stopRetirementWorkers(t, f.o)
	m := retiredTestOwnership(t, f)
	p := startCheckpointHolderWithParent(t, f, m, true, filepath.Join(m.RetirementBaseDir, "checkpoint"))
	beginDeletingForTest(t, f)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = f.o.finalizeSandboxDeleteOnce(ctx, f.sb.ID)
	r, err := p.accounts.objects.Read(m.MemoryID)
	if err != nil || !r.Deleted {
		t.Fatalf("Holder cancellation waited on its own parent pin: deleting=%t deleted=%t err=%v", r.Deleting, r.Deleted, err)
	}
	if err := p.wait(); err != nil {
		t.Fatal(err)
	}
	if _, err := p.accounts.state.EndClient(p.accounts.child.ClientID); err != nil {
		t.Fatal(err)
	}
	if _, err := p.accounts.state.EndClient(p.accounts.runtime.ClientID); err != nil {
		t.Fatal(err)
	}
	if err := f.o.finalizeSandboxDeleteOnce(ctx, f.sb.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(f.sb.BaseDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("BaseDir remains: %v", err)
	}
}
