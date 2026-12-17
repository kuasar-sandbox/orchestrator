package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
)

func liveFixture(t *testing.T, s *Store, id string, limit int) (LivePublication, types.ResumeSource) {
	t.Helper()
	ctx := context.Background()
	sb := sandboxInsertFixture(id, 0)
	if err := s.InsertSandbox(ctx, sb); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.SetPausing(ctx, id, sb.RunID, true); !ok || err != nil {
		t.Fatal(ok, err)
	}
	source := types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: "file://first.sandbox"}
	if ok, err := s.CommitPaused(ctx, id, sb.RunID, source, "same"); !ok || err != nil {
		t.Fatal(ok, err)
	}
	p := LivePublication{SandboxID: id, CheckpointID: "same", InstanceID: sb.InstanceID, Plan: []byte("frozen")}
	p, err := p.Next(time.Now().UnixMilli(), 0, limit, 10)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.PublishLive(ctx, p, source); err != nil {
		t.Fatal(err)
	}
	return p, source
}

func TestLiveWithdrawWithoutReadingPlan(t *testing.T) {
	ctx, s := t.Context(), testStore(t)
	p, source := liveFixture(t, s, "damaged", 1)
	if _, err := s.db.ExecContext(ctx, `UPDATE live_publications SET plan=? WHERE export_id=?`, []byte("invalid"), p.ExportID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.LivePublication(ctx, p.SandboxID, p.CheckpointID, true); err == nil {
		t.Fatal("corrupt plan accepted for renewal")
	}
	metadata, err := s.LivePublication(ctx, p.SandboxID, p.CheckpointID, false)
	if err != nil || metadata.Plan != nil {
		t.Fatal("withdrawal needs metadata only", err)
	}
	if err = s.WithdrawLive(ctx, metadata, source); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ReserveLive(ctx, p, "whole", "", 1); !errors.Is(err, ErrLiveClosed) {
		t.Fatal("withdrawn plan admitted a reader", err)
	}
}

func TestLiveGenerationQuotaAndLogicalDeletion(t *testing.T) {
	ctx, s := context.Background(), testStore(t)
	p, source := liveFixture(t, s, "left", 1)
	q, _ := liveFixture(t, s, "right", 1)
	if p.ExportID == q.ExportID {
		t.Fatal("checkpoint collision")
	}
	if _, err := s.DeleteCheckpoint(ctx, p.SandboxID, p.CheckpointID); !errors.Is(err, ErrLiveProtected) {
		t.Fatal("active without readers", err)
	}
	sb, _ := s.Get(ctx, p.SandboxID)
	if _, err := s.BeginSandboxDelete(ctx, sb); !errors.Is(err, ErrLiveProtected) {
		t.Fatal("parent", err)
	}
	a, err := s.ReserveLive(ctx, p, "workspace", "data", 2)
	if err != nil {
		t.Fatal(err)
	}
	a.Boot, a.Invocation, a.PID, a.StartTicks = "boot", "unit", 42, 1
	if err = s.IdentifyLive(ctx, a); err != nil {
		t.Fatal(err)
	}
	if err = s.WithdrawLive(ctx, p, source); err != nil {
		t.Fatal(err)
	}
	closed, err := s.LiveByExport(ctx, p.ExportID)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := closed.Next(time.Now().UnixMilli(), 100000, 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.ExportID != p.ExportID || reopened.Generation != 2 {
		t.Fatal(reopened)
	}
	if err = s.PublishLive(ctx, reopened, source); err != nil {
		t.Fatal(err)
	}
	if err = s.AdmitLive(ctx, a); !errors.Is(err, ErrLiveClosed) {
		t.Fatal("old generation", err)
	}
	if _, err = s.ReserveLive(ctx, reopened, "whole", "", 2); !errors.Is(err, ErrLiveBusy) {
		t.Fatal("starting not counted", err)
	}
	if _, err = s.FinishLive(ctx, a); err != nil {
		t.Fatal(err)
	}
	b, err := s.ReserveLive(ctx, reopened, "sandbox", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.ReserveLive(ctx, q, "whole", "", 1); !errors.Is(err, ErrLiveBusy) {
		t.Fatal("node limit", err)
	}
	b.Boot, b.Invocation, b.PID, b.StartTicks = "boot", "other", 45, 2
	if err = s.IdentifyLive(ctx, b); err != nil {
		t.Fatal(err)
	}
	if err = s.AdmitLive(ctx, b); err != nil {
		t.Fatal(err)
	}
	if err = s.WithdrawLive(ctx, p, source); !errors.Is(err, ErrLiveStale) {
		t.Fatal("old revision withdrew new plan", err)
	}
	if err = s.WithdrawLive(ctx, reopened, types.ResumeSource{}); !errors.Is(err, ErrLiveStale) {
		t.Fatal("different pair withdrew new plan", err)
	}
	if err = s.WithdrawLive(ctx, reopened, source); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.DeleteCheckpoint(ctx, p.SandboxID, p.CheckpointID); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if cp, err := s.Checkpoint(ctx, p.SandboxID, p.CheckpointID); cp != nil || err != nil {
		t.Fatal(cp, err)
	}
	if roots, err := s.Checkpoints(ctx, p.SandboxID); len(roots) != 1 || err != nil {
		t.Fatal("lost physical root", err)
	}
	if err = s.CheckCheckpointQuota(ctx, p.SandboxID); err != nil {
		t.Fatal(err)
	}
	if changed, err := s.FinishLive(ctx, b); !changed || err != nil {
		t.Fatal(changed, err)
	}
	if changed, err := s.FinishLive(ctx, b); changed || err != nil {
		t.Fatal(changed, err)
	}
	if _, err = s.LiveByExport(ctx, p.ExportID); !errors.Is(err, ErrLiveClosed) {
		t.Fatal(err)
	}
	if q2, err := s.LiveByExport(ctx, q.ExportID); err != nil || q2.SandboxID != "right" {
		t.Fatal(q2, err)
	}
}

func TestLiveRenewExpiryAndProtectedRetention(t *testing.T) {
	p := LivePublication{}
	p, _ = p.Next(100, 10, 2, 10)
	next, _ := p.Next(101, 3, 0, 10)
	if next.ExpiresAt != 110 || next.Generation != 1 {
		t.Fatal(next)
	}
	if _, err := p.Next(102, 0, 3, 10); err == nil {
		t.Fatal("limit changed")
	}
	next, _ = p.Next(110, 0, 0, 10)
	next, _ = next.Next(111, 400, 0, 10)
	if next.Generation != 2 || next.ExpiresAt != 0 || next.ExportID != p.ExportID {
		t.Fatal(next)
	}
	ctx, s := context.Background(), testStore(t)
	for i := 0; i < 129; i++ {
		id := fmt.Sprintf("id%03d", i)
		p, source := liveFixture(t, s, id, 1)
		if i == 128 {
			if err := s.WithdrawLive(ctx, p, source); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Put(ctx, retentionDeadSandbox(id, 1)); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := s.DeadSandboxesForRetention(ctx, 2, 128)
	if err != nil || len(rows) != 1 || rows[0].ID != "id128" {
		t.Fatalf("retention got %d, %v", len(rows), err)
	}
}

func TestLiveSchemaUpgradePreservesExistingRows(t *testing.T) {
	ctx := t.Context()
	s := testStore(t)
	_, source := liveFixture(t, s, "upgrade", 2)
	before, err := s.Get(ctx, "upgrade")
	if err != nil {
		t.Fatal(err)
	}
	// Model a database last opened by a release without any Live tables.
	if _, err = s.db.ExecContext(ctx, "DROP TRIGGER mark_deleting_live; DROP TABLE live_sessions; DROP TABLE live_publications;"); err != nil {
		t.Fatal(err)
	}
	var seq int
	var name, path string
	if err = s.db.QueryRow("PRAGMA database_list").Scan(&seq, &name, &path); err != nil || path == "" {
		t.Fatal(path, err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		next, err := Open(path, s.box)
		if err != nil {
			t.Fatal(err)
		}
		got, e := next.Get(ctx, "upgrade")
		if e != nil || got == nil || got.InstanceID != before.InstanceID {
			t.Fatal("owner changed", e)
		}
		row, e := next.Checkpoint(ctx, "upgrade", "same")
		if e != nil || row == nil || row.Source != source {
			t.Fatal("lost retained source", e)
		}
		states, e := next.LiveStates(ctx, "upgrade")
		if e != nil || len(states) != 0 {
			t.Fatal("implicit publication", e)
		}
		if e = next.Close(); e != nil {
			t.Fatal(e)
		}
	}
}

func TestLiveResetCommitsResolvedBindingsWithRoot(t *testing.T) {
	st, ctx := testStore(t), t.Context()
	sb := sandboxInsertFixture("live-reset", 0)
	sb.AutoReset = true
	disk := rtconfig.DiskV1{Kind: "disk", Version: 1, Base: manifest.NewLiveObjectRef([32]byte{3}).String()}
	sb.Import = &types.ImportState{Revision: 5, EverRan: true, Disks: []types.LiveDiskBinding{
		{Name: "empty", Run: sb.RunID, Disk: disk, Pending: true},
		{Name: "bound", Run: sb.RunID, Disk: disk, Pending: true, Alias: "disk"},
	}}
	if err := st.InsertSandbox(ctx, sb); err != nil {
		t.Fatal(err)
	}
	if ok, err := st.CommitSandboxDead(ctx, sb); !ok || err != nil {
		t.Fatal("terminal", ok, err)
	}
	dead, err := st.Get(ctx, sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	src := types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: "file://recovered.sandbox"}
	if ok, err := st.CommitSandboxReset(ctx, dead, src); ok || !errors.Is(err, ErrLiveStale) {
		t.Fatal("unresolved", ok, err)
	}
	dead.Import.Disks = dead.Import.Disks[1:]
	dead.Import.Disks[0].Pending = false
	stale := *dead
	stale.DeadToken += "-old"
	if ok, err := st.CommitSandboxReset(ctx, &stale, src); ok || err != nil {
		t.Fatal("stale", ok, err)
	}
	got, err := st.Get(ctx, sb.ID)
	if err != nil || got.State != types.StateDead || got.ResumeSource == src || got.Import.Revision != 5 ||
		len(got.Import.Disks) != 2 || !got.Import.Disks[0].Pending || !got.Import.Disks[1].Pending {
		t.Fatal("stale commit mutated pending state", err)
	}
	if ok, err := st.CommitSandboxReset(ctx, dead, src); !ok || err != nil {
		t.Fatal("commit", ok, err)
	}
	got, err = st.Get(ctx, sb.ID)
	if err != nil || got.State != types.StatePaused || got.ResumeSource != src || got.Import.Revision != 6 ||
		len(got.Import.Disks) != 1 || got.Import.Disks[0].Pending || got.Import.Disks[0].Alias != "disk" {
		t.Fatal("root and disk resolution not committed together", err)
	}
}

func TestLiveImportFailureFencesOriginalRun(t *testing.T) {
	for _, run := range []string{"", "assigned"} {
		t.Run("runner-"+run, func(t *testing.T) {
			st, ctx := testStore(t), t.Context()
			sb := sandboxInsertFixture("first-live", 0)
			sb.State, sb.LaunchMode, sb.RunID = types.StateStarting, types.LaunchCold, run
			if run == "" {
				sb.VswitchPort, sb.FloatingIP, sb.InnerIP, sb.PortMAC = "", "", "", ""
			}
			sb.ResumeSource = types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: manifest.NewLiveObjectRef([32]byte{9}).String()}
			sb.Import = &types.ImportState{Original: sb.ResumeSource, Imported: true, Root: &livesource.Source{}}
			if err := st.InsertSandbox(ctx, sb); err != nil {
				t.Fatal(err)
			}
			sb, err := st.Get(ctx, sb.ID)
			if err != nil {
				t.Fatal(err)
			}
			stale := *sb
			stale.PressureVersion++
			if ok, err := st.RollbackStartingDead(ctx, &stale); err != nil || ok {
				t.Fatal("stale generation", ok, err)
			}
			stale = *sb
			stale.RunID = "other-run"
			if ok, err := st.RollbackStartingDead(ctx, &stale); err != nil || ok {
				t.Fatal("stale", ok, err)
			}
			if ok, err := st.CommitSandboxDead(ctx, sb); err == nil || ok {
				t.Fatal("unfenced", ok, err)
			}
			if ok, err := st.RollbackStartingDead(ctx, sb); err != nil || !ok {
				t.Fatal("failed import", ok, err)
			}
			got, err := st.Get(ctx, sb.ID)
			if err != nil || got.State != types.StateDead || got.DeadRunID != sb.RunID || got.RunID != "" {
				t.Fatal("terminal state", err)
			}
		})
	}
}

func TestLiveColdCommitFencesImportedPair(t *testing.T) {
	st, ctx := testStore(t), t.Context()
	sb := sandboxInsertFixture("cold-live", 0)
	sb.State, sb.LaunchMode = types.StateStarting, types.LaunchCold
	pair := types.ResumeSource{Kind: types.ResumeSourceSnapshot, Ref: manifest.NewLiveObjectRef([32]byte{1}).String(), SandboxRef: manifest.NewLiveObjectRef([32]byte{2}).String()}
	sb.ResumeSource = pair
	sb.Import = &types.ImportState{Imported: true, Root: &livesource.Source{}, Original: pair}
	if err := st.InsertSandbox(ctx, sb); err != nil {
		t.Fatal(err)
	}
	cold := sb.Import.ColdSource()
	for _, bad := range []types.ResumeSource{pair, {Kind: types.ResumeSourceSandbox, Ref: pair.Ref}} {
		if ok, err := st.CommitPreparedRunning(ctx, sb, bad); ok || err == nil {
			t.Fatal("accepted other root", ok, err)
		}
	}
	stale := *sb
	original := *sb.Import
	stale.Import = &original
	stale.ResumeSource.Ref = manifest.NewLiveObjectRef([32]byte{3}).String()
	original.Original = stale.ResumeSource
	if ok, err := st.CommitPreparedRunning(ctx, &stale, cold); ok || err != nil {
		t.Fatal("stale source", ok, err)
	}
	if ok, err := st.CommitPreparedRunning(ctx, sb, cold); !ok || err != nil {
		t.Fatal(ok, err)
	}
	got, err := st.Get(ctx, sb.ID)
	if err != nil || got.ResumeSource != cold || !got.Import.Cold || !got.Import.EverRan || got.Import.Original != pair {
		t.Fatal("durable projection", err)
	}
}

func TestLiveResetAfterExitBeforeRunningCommit(t *testing.T) {
	for _, mode := range []string{"template", "memory", "cold"} {
		t.Run(mode, func(t *testing.T) {
			st, ctx := testStore(t), t.Context()
			sb := sandboxInsertFixture("live-lost", 0)
			sb.ResumeSource = types.ResumeSource{}
			sb.AutoReset = true
			sb.State, sb.LaunchMode = types.StateStarting, types.LaunchMemory
			rt := manifest.RuntimeIdentity{Basename: "runtime", Digest: strings.Repeat("a", 64)}
			snap := manifest.NewLiveObjectRef([32]byte{1})
			snap.Runtime = rt
			pair := types.ResumeSource{Kind: types.ResumeSourceSnapshot, Ref: snap.String(), SandboxRef: manifest.NewLiveObjectRef([32]byte{2}).String()}
			route := livesource.Route{ExportID: "50000000-0000-4000-8000-000000000000", Address: "127.0.0.1:2048", ExpiresAt: 1}
			sb.Import = &types.ImportState{Template: mode == "template", Imported: mode != "template", Original: pair, Root: &livesource.Source{Route: route}}
			if sb.Import.Imported {
				sb.ResumeSource = pair
			} else {
				ref, err := route.Locator(rt)
				if err != nil {
					t.Fatal(err)
				}
				sb.TemplateID = types.TemplateID{Profile: sb.Profile, Kind: types.KindSnp, Ref: ref}.String()
			}
			if mode == "cold" {
				sb.LaunchMode = types.LaunchCold
			}
			if err := st.InsertSandbox(ctx, sb); err != nil {
				t.Fatal(err)
			}
			if ok, err := st.AcceptSandboxExecutionResult(ctx, sb.ID, sb.RunID, sandboxRunResult(sb.ID, sb.RunID, 7)); err != nil || !ok {
				t.Fatal(ok, err)
			}
			if ok, err := st.RollbackStartingDead(ctx, sb); err != nil || !ok {
				t.Fatal(ok, err)
			}
			dead, err := st.Get(ctx, sb.ID)
			if err != nil || dead.Import.EverRan || dead.Import.Cold != (mode == "cold") {
				t.Fatal("lost launch view", err)
			}
			src := types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: "file://recovered.sandbox"}
			if ok, err := st.CommitSandboxReset(ctx, dead, src); err != nil || !ok {
				t.Fatal(ok, err)
			}
			got, err := st.Get(ctx, sb.ID)
			if err != nil || got.State != types.StatePaused || got.LaunchSource() != src || !got.Import.EverRan || got.LiveSandboxOnly() != (mode == "cold") {
				t.Fatal("expired initial source after Reset", err)
			}
		})
	}
}

func TestLiveRepeatedIssueWithdrawalAndDeleteRace(t *testing.T) {
	ctx, s := t.Context(), testStore(t)
	p, root := liveFixture(t, s, "reissue", 1)
	for range 2 {
		if err := s.ConfirmLive(ctx, p, root); err != nil {
			t.Fatal("reissue", err)
		}
	}
	if err := s.ConfirmLive(ctx, p, types.ResumeSource{}); !errors.Is(err, ErrLiveStale) {
		t.Fatal("different root", err)
	}
	for range 2 {
		if err := s.WithdrawLive(ctx, p, root); err != nil {
			t.Fatal("idempotent withdrawal", err)
		}
	}
	if err := s.ConfirmLive(ctx, p, root); !errors.Is(err, ErrLiveStale) {
		t.Fatal("withdrawal lost", err)
	}
	current, err := s.LiveByExport(ctx, p.ExportID)
	if err != nil || current.Revision != p.Revision+1 || !current.Withdrawn {
		t.Fatal("unexpected revision", err)
	}
	reopened, err := current.Next(time.Now().UnixMilli(), 0, 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	sb, err := s.Get(ctx, p.SandboxID)
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	done := make(chan error, 1)
	go func() { <-start; done <- s.PublishLive(ctx, reopened, root) }()
	close(start)
	accepted, delErr := s.BeginSandboxDelete(ctx, sb)
	pubErr := <-done
	if pubErr == nil {
		if accepted || !errors.Is(delErr, ErrLiveProtected) {
			t.Fatal("publication won without a protected conflict", accepted, delErr)
		}
		if err = s.WithdrawLive(ctx, p, root); !errors.Is(err, ErrLiveStale) {
			t.Fatal("stale withdrawal closed a new generation", err)
		}
	} else if !errors.Is(pubErr, ErrLiveStale) || !accepted || delErr != nil {
		t.Fatal("delete must fence publication", pubErr, accepted, delErr)
	}
}
