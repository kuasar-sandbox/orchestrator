package store

import (
	"context"
	"fmt"
	"time"
)

// MaintenanceBlockers is a single SQLite snapshot. Registered templates and
// unassigned warm units are inert. A retiring runner or memory holder is not.
type MaintenanceBlockers struct {
	Sandboxes        int
	QueuedBuilds     int
	RunningBuilds    int
	OwnedRuns        int
	LivePublications int
	LiveSessions     int
}

func (s *Store) MaintenanceBlockers(ctx context.Context) (MaintenanceBlockers, error) {
	var b MaintenanceBlockers
	err := s.db.QueryRowContext(ctx, `SELECT
        (SELECT count(*) FROM sandboxes WHERE state NOT IN ('dead','paused')
             OR run_id<>'' OR vswitch_port<>'' OR reset_state='pending' OR delete_shutdown_run_id<>''
             OR (state='paused' AND (floatingip<>'' OR inner_ip<>'' OR port_mac<>'' OR run_dir<>'' OR envd_uds<>'' OR ci_uds<>''))),
        (SELECT count(*) FROM builds WHERE status='waiting'),
        (SELECT count(*) FROM builds WHERE status<>'waiting' AND
             (status='building' OR delete_requested_unix>0 OR NOT (`+buildOwnerFreeSQL+`))),
        (SELECT count(*) FROM run_pool_ownership WHERE
             coalesce(json_extract(ownership,'$.task_id'),'')<>''
             OR coalesce(json_extract(ownership,'$.retirement_operation_id'),'')<>''
             OR json_extract(ownership,'$.role')='memory-holder'),
        (SELECT count(*) FROM live_publications WHERE withdrawn=0 AND deleting_at=0 AND (expires_at=0 OR expires_at>?)),
        (SELECT count(*) FROM live_sessions)`, time.Now().UnixMilli()).Scan(
		&b.Sandboxes, &b.QueuedBuilds, &b.RunningBuilds, &b.OwnedRuns, &b.LivePublications, &b.LiveSessions)
	return b, err
}

func (s *Store) MaintenancePhase(ctx context.Context) (string, error) {
	var phase string
	err := s.db.QueryRowContext(ctx, `SELECT phase FROM node_maintenance WHERE id=1`).Scan(&phase)
	return phase, err
}

func (s *Store) CommitMaintenancePhase(ctx context.Context, from, to string) error {
	result, err := s.db.ExecContext(ctx, `UPDATE node_maintenance SET phase=? WHERE id=1 AND phase=?`, to, from)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("unexpected maintenance state, expected %q", from)
	}
	return nil
}
