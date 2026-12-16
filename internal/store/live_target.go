package store

import (
	"context"
	"encoding/json"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
)

// Plan rows written before Live remain JSON arrays. The versioned envelope
// shares their authenticated instance binding and atomic insertion.
type savedImport struct {
	Version int
	Plan    []workspace.Prepared
	Target  *types.ImportState
}

func decodePlan(plain []byte, sb *types.Sandbox) error {
	if len(plain) > 0 && plain[0] == '{' {
		var saved savedImport
		if err := json.Unmarshal(plain, &saved); err != nil {
			return err
		}
		if saved.Version != 1 || saved.Target == nil {
			return ErrLiveStale
		}
		sb.WorkspacePlan, sb.Import = saved.Plan, saved.Target
		return nil
	}
	return json.Unmarshal(plain, &sb.WorkspacePlan)
}

// SaveImport performs a compare-and-set on the particular run and dependency
// revision. No stale callback can replace a newer disk or launch choice.
func (s *Store) SaveImport(ctx context.Context, sb *types.Sandbox) error {
	return s.saveImport(ctx, sb, nil)
}

// RefreshImport replaces the public template locator in the same guarded
// write as its encrypted route. Ordinary updates never rewrite provenance.
func (s *Store) RefreshImport(ctx context.Context, sb *types.Sandbox, templateID string) error {
	if sb.State != types.StatePaused || templateID == "" {
		return ErrLiveStale
	}
	return s.saveImport(ctx, sb, &templateID)
}

func (s *Store) saveImport(ctx context.Context, sb *types.Sandbox, templateID *string) error {
	if sb.Import == nil {
		return ErrLiveStale
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var before string
	if err = tx.QueryRowContext(ctx, `SELECT workspace_plan_enc FROM sandboxes WHERE id=? AND instance_id=? AND state=? AND run_id=?`, sb.ID, sb.InstanceID, sb.State, sb.RunID).Scan(&before); err != nil {
		return err
	}
	old := types.Sandbox{ID: sb.ID, InstanceID: sb.InstanceID}
	if before != "" {
		raw, err := s.box.DecryptAAD(before, workspacePlanAAD(sb))
		if err != nil {
			return err
		}
		if err = decodePlan(raw, &old); err != nil {
			return err
		}
	}
	if old.Import == nil && sb.Import.Revision != 0 || old.Import != nil && old.Import.Revision != sb.Import.Revision {
		return ErrLiveStale
	}
	next := *sb.Import
	next.Revision++
	updated := *sb
	updated.Import = &next
	encrypted, err := s.encryptWorkspacePlan(&updated)
	if err != nil {
		return err
	}
	r, err := tx.ExecContext(ctx, `UPDATE sandboxes SET workspace_plan_enc=?,template_id=COALESCE(?,template_id) WHERE id=? AND instance_id=? AND state=? AND run_id=? AND workspace_plan_enc=? AND (? IS NULL OR template_id=?)`, encrypted, templateID, sb.ID, sb.InstanceID, sb.State, sb.RunID, before, templateID, sb.TemplateID)
	if err != nil {
		return err
	}
	if n, _ := r.RowsAffected(); n != 1 {
		return ErrLiveStale
	}
	if err = tx.Commit(); err == nil {
		sb.Import = &next
		if templateID != nil {
			sb.TemplateID = *templateID
		}
	}
	return err
}
