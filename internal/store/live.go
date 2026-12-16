package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

// A one-to-one extension keeps the checkpoint's composite identity and
// allows existing rows to stay untouched until their first publication.
const liveSchema = `
CREATE TABLE IF NOT EXISTS live_publications (
 sandbox_id TEXT NOT NULL,checkpoint_id TEXT NOT NULL,instance_id TEXT NOT NULL,
 export_id TEXT NOT NULL UNIQUE, generation INTEGER NOT NULL, revision INTEGER NOT NULL,
 published_at INTEGER NOT NULL,expires_at INTEGER NOT NULL,withdrawn INTEGER NOT NULL,
 max_sessions INTEGER NOT NULL,deleting_at INTEGER NOT NULL DEFAULT 0,
 plan BLOB NOT NULL, digest BLOB NOT NULL,
 PRIMARY KEY(sandbox_id,checkpoint_id),
 FOREIGN KEY(sandbox_id,checkpoint_id) REFERENCES sandbox_checkpoints(sandbox_id,checkpoint_id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS live_sessions (
 session_id TEXT PRIMARY KEY,export_id TEXT NOT NULL REFERENCES live_publications(export_id) ON DELETE RESTRICT,
 instance_id TEXT NOT NULL,generation INTEGER NOT NULL,view TEXT NOT NULL,disk TEXT NOT NULL,
 unit TEXT NOT NULL,invocation TEXT NOT NULL,boot TEXT NOT NULL,pid INTEGER NOT NULL,start_ticks INTEGER NOT NULL,admitted INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS live_sessions_export ON live_sessions(export_id);
CREATE TRIGGER IF NOT EXISTS mark_deleting_live AFTER UPDATE OF state ON sandboxes
 WHEN NEW.state='deleting' AND OLD.state<>'deleting'
 BEGIN UPDATE live_publications SET deleting_at=CAST(unixepoch('subsec')*1000 AS INTEGER),revision=revision+1 WHERE sandbox_id=NEW.id AND deleting_at=0; END;
`

var (
	ErrLiveProtected = types.ErrLiveProtected
	ErrLiveStale     = errors.New("Live publication changed")
	ErrLiveBusy      = errors.New("Live publication at capacity")
	ErrLiveClosed    = errors.New("Live publication closed")
)

type LivePublication struct {
	SandboxID, CheckpointID, InstanceID, ExportID            string
	Generation, Revision, PublishedAt, ExpiresAt, DeletingAt int64
	Withdrawn                                                bool
	MaxSessions, Starting, Sessions                          int
	Plan                                                     []byte
}

func (p LivePublication) State(now int64) string {
	switch {
	case p.ExportID == "":
		return "unpublished"
	case p.Withdrawn:
		return "withdrawn"
	case p.ExpiresAt != 0 && now >= p.ExpiresAt:
		return "expired"
	default:
		return "published"
	}
}

func (p LivePublication) Active(now int64) bool {
	return p.DeletingAt == 0 && p.State(now) == "published"
}

// Next computes a candidate for signing and size checks before any state
// changes. Zero TTL on a renewal preserves the current deadline.
func (p LivePublication) Next(now, ttlMs int64, max, limit int) (LivePublication, error) {
	if p.DeletingAt != 0 || ttlMs < 0 || max < 0 || max > limit || limit <= 0 || now <= 0 || now+ttlMs < now {
		return p, ErrLiveStale
	}
	if !p.Active(now) {
		if p.ExportID == "" {
			p.ExportID = uuid.NewString()
		}
		p.Withdrawn = false
		p.Generation++
		p.PublishedAt = now
		p.ExpiresAt = 0
		if ttlMs > 0 {
			p.ExpiresAt = now + ttlMs
		}
		p.MaxSessions = limit
		if max != 0 {
			p.MaxSessions = max
		}
	} else {
		if max != 0 && max != p.MaxSessions {
			return p, ErrLiveStale
		}
		if ttlMs > 0 && p.ExpiresAt > 0 && p.ExpiresAt < now+ttlMs {
			p.ExpiresAt = now + ttlMs
		}
	}
	p.Revision++
	return p, nil
}

const liveColumns = `p.sandbox_id,p.checkpoint_id,p.instance_id,p.export_id,p.generation,p.revision,p.published_at,p.expires_at,p.withdrawn,p.max_sessions,p.deleting_at,
(SELECT count(*) FROM live_sessions WHERE export_id=p.export_id AND admitted=0),
(SELECT count(*) FROM live_sessions WHERE export_id=p.export_id AND admitted=1)`

func scanPublication(row interface{ Scan(...any) error }, plan bool) (LivePublication, error) {
	var p LivePublication
	var digest []byte
	fields := []any{&p.SandboxID, &p.CheckpointID, &p.InstanceID, &p.ExportID, &p.Generation, &p.Revision, &p.PublishedAt, &p.ExpiresAt, &p.Withdrawn, &p.MaxSessions, &p.DeletingAt, &p.Starting, &p.Sessions}
	if plan {
		fields = append(fields, &p.Plan, &digest)
	}
	if err := row.Scan(fields...); err != nil {
		return p, err
	}
	if plan {
		sum := sha256.Sum256(p.Plan)
		if string(sum[:]) != string(digest) {
			return LivePublication{}, errors.New("invalid frozen Live plan checksum")
		}
	}
	return p, nil
}

// Withdrawal must remain possible even if the plan cannot be loaded.
func (s *Store) LivePublication(ctx context.Context, sid, cid string, withPlan bool) (LivePublication, error) {
	columns := liveColumns
	if withPlan {
		columns += ",plan,digest"
	}
	p, err := scanPublication(s.db.QueryRowContext(ctx, `SELECT `+columns+` FROM live_publications p WHERE sandbox_id=? AND checkpoint_id=?`, sid, cid), withPlan)
	if errors.Is(err, sql.ErrNoRows) {
		return LivePublication{SandboxID: sid, CheckpointID: cid}, nil
	}
	return p, err
}

func (s *Store) LiveByExport(ctx context.Context, id string) (LivePublication, error) {
	p, err := scanPublication(s.db.QueryRowContext(ctx, `SELECT `+liveColumns+`,plan,digest FROM live_publications p WHERE export_id=?`, id), true)
	if errors.Is(err, sql.ErrNoRows) {
		return p, ErrLiveClosed
	}
	return p, err
}

// The list path does not deserialize or verify large plans. An unsupported
// plan still has to be visible and protected until explicitly withdrawn.
func (s *Store) LiveStates(ctx context.Context, sid string) (map[string]LivePublication, error) {
	return liveStates(ctx, s.db, sid)
}

func liveStates(ctx context.Context, q checkpointRows, sid string) (map[string]LivePublication, error) {
	rows, err := q.QueryContext(ctx, `SELECT `+liveColumns+` FROM live_publications p WHERE sandbox_id=?`, sid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]LivePublication{}
	for rows.Next() {
		p, err := scanPublication(rows, false)
		if err != nil {
			return nil, err
		}
		out[p.CheckpointID] = p
	}
	return out, rows.Err()
}

const liveRetainedPair = `EXISTS(SELECT 1 FROM sandbox_checkpoints c JOIN sandboxes s ON s.id=c.sandbox_id WHERE c.sandbox_id=? AND c.checkpoint_id=? AND s.instance_id=? AND s.state<>'deleting' AND c.source_kind=? AND c.source_ref=? AND c.sandbox_ref=?)`

// ConfirmLive validates a signed, unchanged reissue without taking a new
// revision. A racing withdrawal or new generation must never be undone.
func (s *Store) ConfirmLive(ctx context.Context, p LivePublication, source types.ResumeSource) error {
	sum := sha256.Sum256(p.Plan)
	var current bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM live_publications
 WHERE export_id=? AND revision=? AND generation=? AND sandbox_id=? AND checkpoint_id=? AND instance_id=?
 AND digest=? AND withdrawn=0 AND deleting_at=0 AND (expires_at=0 OR expires_at>CAST(unixepoch('subsec')*1000 AS INTEGER))
 AND `+liveRetainedPair+`)`, p.ExportID, p.Revision, p.Generation, p.SandboxID, p.CheckpointID, p.InstanceID, sum[:],
		p.SandboxID, p.CheckpointID, p.InstanceID, source.Kind, source.Ref, source.SandboxRef).Scan(&current)
	if err != nil {
		return err
	}
	if !current {
		return ErrLiveStale
	}
	return nil
}

func (s *Store) PublishLive(ctx context.Context, p LivePublication, source types.ResumeSource) error {
	if len(p.Plan) == 0 || p.InstanceID == "" || p.MaxSessions <= 0 || p.ExportID == "" || p.Generation <= 0 {
		return ErrLiveStale
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	now := time.Now().UnixMilli()
	if !p.Active(now) {
		return ErrLiveStale
	}
	// Reset replaces the current resume source, never this retained
	// checkpoint. Keep the exact retained pair and parent as the fence.
	var valid bool
	err = tx.QueryRowContext(ctx, `SELECT `+liveRetainedPair, p.SandboxID, p.CheckpointID, p.InstanceID, source.Kind, source.Ref, source.SandboxRef).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return ErrLiveStale
	}
	hash := sha256.Sum256(p.Plan)
	if p.Revision == 1 {
		if p.Generation != 1 {
			return ErrLiveStale
		}
		result, err := tx.ExecContext(ctx, `INSERT INTO live_publications(sandbox_id,checkpoint_id,instance_id,export_id,generation,revision,published_at,expires_at,withdrawn,max_sessions,plan,digest)
 VALUES(?,?,?,?,1,1,?,?,0,?,?,?) ON CONFLICT DO NOTHING`, p.SandboxID, p.CheckpointID, p.InstanceID, p.ExportID, p.PublishedAt, p.ExpiresAt, p.MaxSessions, p.Plan, hash[:])
		if err != nil {
			return err
		}
		if n, _ := result.RowsAffected(); n != 1 {
			return ErrLiveStale
		}
	} else {
		// Crossing the expiry during issuance requires a fresh generation.
		r, err := tx.ExecContext(ctx, `UPDATE live_publications SET revision=revision+1,generation=?,published_at=?,expires_at=?,max_sessions=?,withdrawn=0
 WHERE sandbox_id=? AND checkpoint_id=? AND instance_id=? AND export_id=? AND revision=? AND digest=? AND deleting_at=0
 AND generation+CASE WHEN withdrawn OR (expires_at<>0 AND expires_at<=?) THEN 1 ELSE 0 END=?`,
			p.Generation, p.PublishedAt, p.ExpiresAt, p.MaxSessions, p.SandboxID, p.CheckpointID, p.InstanceID, p.ExportID, p.Revision-1, hash[:], now, p.Generation)
		if err != nil {
			return err
		}
		if n, _ := r.RowsAffected(); n != 1 {
			return ErrLiveStale
		}
	}
	return tx.Commit()
}

func (s *Store) WithdrawLive(ctx context.Context, p LivePublication, source types.ResumeSource) error {
	r, err := s.db.ExecContext(ctx, `UPDATE live_publications SET withdrawn=1,revision=revision+1
 WHERE export_id=? AND revision=? AND sandbox_id=? AND checkpoint_id=? AND instance_id=? AND withdrawn=0 AND deleting_at=0 AND `+liveRetainedPair,
		p.ExportID, p.Revision, p.SandboxID, p.CheckpointID, p.InstanceID,
		p.SandboxID, p.CheckpointID, p.InstanceID, source.Kind, source.Ref, source.SandboxRef)
	if err != nil {
		return err
	}
	if n, _ := r.RowsAffected(); n != 1 {
		// Accept only a withdrawal of precisely the revision we saw. A
		// renewal, reopen or deletion in the middle remains a conflict.
		var same bool
		err = s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM live_publications
 WHERE export_id=? AND revision=? AND generation=? AND sandbox_id=? AND checkpoint_id=? AND instance_id=?
 AND withdrawn=1 AND deleting_at=0 AND `+liveRetainedPair+`)`,
			p.ExportID, p.Revision+1, p.Generation, p.SandboxID, p.CheckpointID, p.InstanceID,
			p.SandboxID, p.CheckpointID, p.InstanceID, source.Kind, source.Ref, source.SandboxRef).Scan(&same)
		if err != nil {
			return err
		}
		if same {
			return nil
		}
		return ErrLiveStale
	}
	return nil
}

const noActiveLive = `NOT EXISTS(SELECT 1 FROM live_publications lp WHERE lp.sandbox_id=sandboxes.id AND lp.withdrawn=0 AND lp.deleting_at=0 AND (lp.expires_at=0 OR lp.expires_at>CAST(unixepoch('subsec')*1000 AS INTEGER)))`
const noLiveSessions = `NOT EXISTS(SELECT 1 FROM live_publications lp JOIN live_sessions ls ON ls.export_id=lp.export_id WHERE lp.sandbox_id=sandboxes.id)`

func (s *Store) CheckLiveProtection(ctx context.Context, sid, cid string, readers bool) error {
	return checkLiveProtection(ctx, s.db, sid, cid, readers)
}

func checkLiveProtection(ctx context.Context, q checkpointQuerier, sid, cid string, readers bool) error {
	var active, busy bool
	err := q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM live_publications p WHERE sandbox_id=? AND (?='' OR checkpoint_id=?) AND deleting_at=0 AND withdrawn=0 AND (expires_at=0 OR expires_at>?)),
 EXISTS(SELECT 1 FROM live_publications p JOIN live_sessions l ON l.export_id=p.export_id WHERE sandbox_id=? AND (?='' OR checkpoint_id=?))`, sid, cid, cid, time.Now().UnixMilli(), sid, cid, cid).Scan(&active, &busy)
	if err != nil {
		return err
	}
	if active || readers && busy {
		return ErrLiveProtected
	}
	return nil
}
