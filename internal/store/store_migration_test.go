package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/secretbox"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

func TestOpenAddsCompatibilityColumnsToExistingDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.db")
	box, err := secretbox.NewFromColonHex(strings.Repeat("0", 64))
	if err != nil {
		t.Fatal(err)
	}
	created, err := Open(path, box)
	if err != nil {
		t.Fatal(err)
	}
	if err := created.InsertSandbox(context.Background(), retentionDeadSandbox("legacy-dead", 1)); err != nil {
		t.Fatal(err)
	}
	if err := created.PutBuild(context.Background(), retentionTerminalBuild("legacy-ready", types.BuildReady, 1)); err != nil {
		t.Fatal(err)
	}
	if err := created.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(context.Background(), `ALTER TABLE builds DROP COLUMN runtime_prepare_json`); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if _, err := db.ExecContext(context.Background(), `ALTER TABLE builds DROP COLUMN registration_request_digest`); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	for _, statement := range []string{
		`DROP INDEX idx_sandboxes_dead_retention`,
		`DROP INDEX idx_builds_terminal_retention`,
		`ALTER TABLE sandboxes DROP COLUMN dead_unix`,
		`ALTER TABLE sandboxes DROP COLUMN idle_timeout`,
		`ALTER TABLE sandboxes DROP COLUMN delete_shutdown_run_id`,
		`ALTER TABLE builds DROP COLUMN finished_unix`,
		`ALTER TABLE builds DROP COLUMN runtime_cleanup_pending`,
	} {
		if _, err := db.ExecContext(context.Background(), statement); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	upgraded, err := Open(path, box)
	if err != nil {
		t.Fatalf("upgrade legacy database: %v", err)
	}
	defer upgraded.Close()
	for _, column := range []string{"runtime_prepare_json", "registration_request_digest", "finished_unix", "runtime_cleanup_pending"} {
		var count int
		if err := upgraded.db.QueryRowContext(context.Background(), `
			SELECT count(*) FROM pragma_table_info('builds') WHERE name=?`, column).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 1 {
			t.Fatalf("%s columns = %d, want 1", column, count)
		}
	}
	legacy, err := upgraded.Get(context.Background(), "legacy-dead")
	if err != nil || legacy == nil || legacy.IdleTimeout != nil {
		t.Fatal("legacy idle policy", legacy, err)
	}
	var deadColumns int
	if err := upgraded.db.QueryRowContext(context.Background(), `
		SELECT count(*) FROM pragma_table_info('sandboxes') WHERE name='dead_unix'`).Scan(&deadColumns); err != nil {
		t.Fatal(err)
	}
	if deadColumns != 1 {
		t.Fatalf("dead_unix columns = %d, want 1", deadColumns)
	}
	upgradeUnix := time.Now().Unix()
	dead, err := upgraded.Get(context.Background(), "legacy-dead")
	if err != nil || dead == nil || dead.DeadUnix <= 1 || dead.DeadUnix > upgradeUnix {
		t.Fatalf("legacy dead timestamp = %+v, %v", dead, err)
	}
	ready, err := upgraded.GetBuild(context.Background(), "legacy-ready")
	if err != nil || ready == nil || ready.FinishedUnix <= 1 || ready.FinishedUnix > upgradeUnix {
		t.Fatalf("legacy ready timestamp = %+v, %v", ready, err)
	}
	if rows, err := upgraded.BuildsRequiringRecovery(context.Background()); err != nil || len(rows) != 0 {
		t.Fatalf("migration created pending cleanup for %d builds: %v", len(rows), err)
	}
}

func TestOpenRejectsPreBuildTargetSchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pre-build-target.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(context.Background(), `CREATE TABLE builds (
		build_id TEXT PRIMARY KEY,
		status TEXT NOT NULL,
		api_secret_hash TEXT NOT NULL,
		manifest_key_hash TEXT NOT NULL
	)`)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	box, err := secretbox.NewFromColonHex(strings.Repeat("0", 64))
	if err != nil {
		t.Fatal(err)
	}
	opened, err := Open(path, box)
	if opened != nil {
		_ = opened.Close()
		t.Fatal("Open returned a Store for a pre-build-target schema")
	}
	if err == nil || !strings.Contains(err.Error(), "missing instance_config_enc") {
		t.Fatalf("Open error = %v, want explicit pre-release schema rejection", err)
	}
}
