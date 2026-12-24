package store

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/orchestrator/internal/secretbox"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

func pausedDeadlineFixture(t *testing.T, st *Store) *types.Sandbox {
	t.Helper()
	sb := sandboxInsertFixture("deadline", 0)
	sb.State = types.StatePaused
	sb.RunID, sb.RunDir, sb.EnvdUDS, sb.CiUDS = "", "", "", ""
	sb.FloatingIP, sb.VswitchPort, sb.InnerIP, sb.PortMAC = "", "", "", ""
	if err := st.InsertSandbox(context.Background(), sb); err != nil {
		t.Fatal(err)
	}
	return sb
}

func TestResumeDeadlineUpgradeAndReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "node.db")
	box, err := secretbox.NewFromColonHex(strings.Repeat("0", 64))
	if err != nil {
		t.Fatal(err)
	}
	open := func() *Store {
		t.Helper()
		st, err := Open(path, box)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { st.Close() })
		return st
	}
	st := open()
	sb := pausedDeadlineFixture(t, st)
	// Downgrade the fixture to the old schema with an ordinary paused row.
	if _, err := st.db.Exec(`DROP TRIGGER clear_resume_deadline_intent;
		ALTER TABLE sandboxes DROP COLUMN resume_deadline_intent`); err != nil {
		t.Fatal(err)
	}
	reopen := func() {
		t.Helper()
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
		st = open()
	}
	resume := func(requested *int64, fallback, want int64) {
		t.Helper()
		got, ok, err := st.BeginResume(ctx, sb.ID, requested, fallback, types.LaunchMemory, "/run/new", "", "")
		if err != nil || !ok || got != want {
			t.Fatalf("resume deadline = %d, changed=%v, err=%v, want %d", got, ok, err, want)
		}
	}
	rollback := func() {
		t.Helper()
		starting, err := st.Get(ctx, sb.ID)
		if err != nil || starting == nil {
			t.Fatalf("starting row: %v", err)
		}
		if ok, err := st.RollbackStartingPaused(ctx, starting); err != nil || !ok {
			t.Fatalf("rollback=%v, %v", ok, err)
		}
	}
	reopen()
	resume(nil, 200, 200)
	reopen()
	rollback()
	resume(nil, 300, 300) // implicit failure still re-arms
	rollback()
	if ok, err := st.SetDeadlineIfState(ctx, sb.ID, types.StatePaused, 1); err != nil || !ok {
		t.Fatalf("expired paused deadline: %v, %v", ok, err)
	}
	reopen()
	resume(nil, 400, 1)
	if ok, err := st.SetDeadlineIfState(ctx, sb.ID, types.StateStarting, 0); err != nil || !ok {
		t.Fatalf("unlimited starting deadline: %v, %v", ok, err)
	}
	reopen()
	rollback()
	reopen()
	reopen()
	resume(nil, 500, 0)
	rollback()
	override := int64(601)
	resume(&override, 600, override)
	rollback()
	reopen()
	resume(nil, 700, override)
	rollback()
	unlimited := int64(0)
	resume(&unlimited, 800, 0)
	rollback()
	reopen()
	resume(nil, 900, 0)
}

func TestResumeDeadlineConsumedByExactCommit(t *testing.T) {
	for _, kind := range []string{"image", "prepared", "legacy"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			st := testStore(t)
			sb := pausedDeadlineFixture(t, st)
			explicit := int64(73)
			if _, ok, err := st.BeginResume(ctx, sb.ID, &explicit, 900, types.LaunchMemory, "/run/current", "", ""); err != nil || !ok {
				t.Fatalf("begin=%v, %v", ok, err)
			}
			if ok, err := st.BindStartingRunner(ctx, sb.ID, "current"); err != nil || !ok {
				t.Fatalf("bind=%v, %v", ok, err)
			}
			if ok, err := st.CommitStartingRunning(ctx, sb.ID, "stale"); err != nil || ok {
				t.Fatalf("stale commit=%v, %v", ok, err)
			}
			var intent int
			if err := st.db.QueryRow("SELECT resume_deadline_intent FROM sandboxes WHERE id=?", sb.ID).Scan(&intent); err != nil || intent != 1 {
				t.Fatalf("pending intent=%d, %v", intent, err)
			}
			current, err := st.Get(ctx, sb.ID)
			if err != nil || current == nil {
				t.Fatalf("current: %v", err)
			}
			var ok bool
			switch kind {
			case "image":
				ok, err = st.CommitImageRunning(ctx, current)
			case "prepared":
				ok, err = st.CommitPreparedRunning(ctx, current, current.LaunchSource())
			case "legacy":
				// A downgraded writer has no knowledge of the new column.
				_, err = st.db.Exec(`UPDATE sandboxes SET state='running', launch_mode='' WHERE id=? AND state='starting' AND run_id='current'`, sb.ID)
				ok = err == nil
			}
			if !ok || err != nil {
				t.Fatalf("commit=%v, %v", ok, err)
			}
			// Model the next ordinary pause without writing the intent column.
			if _, err := st.db.Exec(`UPDATE sandboxes SET state='paused',run_id='',run_dir='' WHERE id=? AND state='running'`, sb.ID); err != nil {
				t.Fatal(err)
			}
			deadline, ok, err := st.BeginResume(ctx, sb.ID, nil, 900, types.LaunchMemory, "/run/next", "", "")
			if err != nil || !ok || deadline != 900 {
				t.Fatalf("next pause retained old selection: deadline=%d, ok=%v, err=%v", deadline, ok, err)
			}
		})
	}
}
