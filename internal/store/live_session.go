package store

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// LiveSession identifies a single independently supervised publisher. Counters
// are derived from rows, including rows left behind by older generations.
type LiveSession struct {
	ID, ExportID, InstanceID, SandboxID string
	Generation                          int64
	View, Disk, Unit, Invocation, Boot  string
	PID                                 int
	StartTicks                          int64
	Admitted                            bool
}

const sessionFields = `session_id,export_id,instance_id,generation,view,disk,unit,invocation,boot,pid,start_ticks,admitted`

func (s *Store) ReserveLive(ctx context.Context, p LivePublication, view, disk string, limit int) (LiveSession, error) {
	var l LiveSession
	if (view != "whole" && view != "sandbox" && view != "workspace") || (view == "workspace") != (disk != "") {
		return l, ErrLiveClosed
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return l, err
	}
	defer tx.Rollback()
	current, err := scanPublication(tx.QueryRowContext(ctx, `SELECT `+liveColumns+` FROM live_publications p WHERE export_id=?`, p.ExportID), false)
	if err != nil {
		return l, err
	}
	if !current.Active(time.Now().UnixMilli()) || current.Generation != p.Generation || current.InstanceID != p.InstanceID {
		return l, ErrLiveClosed
	}
	var count int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM live_sessions`).Scan(&count); err != nil {
		return l, err
	}
	if count >= limit || current.Starting+current.Sessions >= current.MaxSessions {
		return l, ErrLiveBusy
	}
	l = LiveSession{SandboxID: current.SandboxID, ID: uuid.NewString(), ExportID: p.ExportID, InstanceID: p.InstanceID, Generation: p.Generation, View: view, Disk: disk}
	l.Unit = "sandbox-live-publish@" + l.ID + ".service"
	_, err = tx.ExecContext(ctx, `INSERT INTO live_sessions(`+sessionFields+`) VALUES(?,?,?,?,?,?,?,'','',0,0,0)`, l.ID, l.ExportID, l.InstanceID, l.Generation, view, disk, l.Unit)
	if err != nil {
		return l, err
	}
	return l, tx.Commit()
}

func (s *Store) IdentifyLive(ctx context.Context, l LiveSession) error {
	if l.PID <= 0 || l.StartTicks <= 0 || l.Boot == "" || l.Invocation == "" {
		return ErrLiveStale
	}
	r, err := s.db.ExecContext(ctx, `UPDATE live_sessions SET invocation=?,boot=?,pid=?,start_ticks=? WHERE session_id=? AND unit=? AND pid=0 AND admitted=0`, l.Invocation, l.Boot, l.PID, l.StartTicks, l.ID, l.Unit)
	if err != nil {
		return err
	}
	if n, _ := r.RowsAffected(); n != 1 {
		return ErrLiveStale
	}
	return nil
}

// AdmitLive is the linearization point shared with close and expiry.
// SQLite evaluates the wall clock after acquiring its writer lock.
func (s *Store) AdmitLive(ctx context.Context, l LiveSession) error {
	r, err := s.db.ExecContext(ctx, `UPDATE live_sessions SET admitted=1 WHERE session_id=? AND admitted=0 AND pid>0 AND invocation=? AND boot=? AND pid=? AND start_ticks=?
 AND EXISTS(SELECT 1 FROM live_publications p WHERE p.export_id=live_sessions.export_id AND p.instance_id=live_sessions.instance_id AND p.generation=live_sessions.generation AND p.deleting_at=0 AND withdrawn=0 AND (expires_at=0 OR expires_at>CAST(unixepoch('subsec')*1000 AS INTEGER)))`, l.ID, l.Invocation, l.Boot, l.PID, l.StartTicks)
	if err != nil {
		return err
	}
	if n, _ := r.RowsAffected(); n != 1 {
		return ErrLiveClosed
	}
	return nil
}

func (s *Store) LiveSessions(ctx context.Context) ([]LiveSession, error) {
	// Reaping an exited publisher must work even if its plan is damaged.
	// The foreign key keeps this metadata alive through session removal.
	rows, err := s.db.QueryContext(ctx, `SELECT `+sessionFields+`,
 (SELECT p.sandbox_id FROM live_publications p WHERE p.export_id=live_sessions.export_id)
 FROM live_sessions`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []LiveSession
	for rows.Next() {
		var l LiveSession
		if err = rows.Scan(&l.ID, &l.ExportID, &l.InstanceID, &l.Generation, &l.View, &l.Disk, &l.Unit, &l.Invocation, &l.Boot, &l.PID, &l.StartTicks, &l.Admitted, &l.SandboxID); err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

// FinishLive is called only when the unit and pending start are both gone.
// The caller schedules ordinary cleanup when the last reader releases a root.
func (s *Store) FinishLive(ctx context.Context, l LiveSession) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	r, err := tx.ExecContext(ctx, `DELETE FROM live_sessions WHERE session_id=? AND export_id=? AND instance_id=? AND generation=? AND invocation=?`, l.ID, l.ExportID, l.InstanceID, l.Generation, l.Invocation)
	if err != nil {
		return false, err
	}
	if n, _ := r.RowsAffected(); n == 0 {
		return false, nil
	}
	r, err = tx.ExecContext(ctx, `DELETE FROM sandbox_checkpoints AS c WHERE EXISTS(SELECT 1 FROM live_publications p WHERE p.export_id=? AND p.deleting_at<>0 AND p.sandbox_id=c.sandbox_id AND p.checkpoint_id=c.checkpoint_id AND NOT EXISTS(SELECT 1 FROM live_sessions WHERE export_id=p.export_id))`, l.ExportID)
	if err != nil {
		return false, err
	}
	n, _ := r.RowsAffected()
	return n == 1, tx.Commit()
}
