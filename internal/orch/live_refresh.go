package orch

import (
	"context"
	"reflect"

	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

// Both credentials have already been authenticated. Compare the unprojected
// source as well as the selected E/S view before changing its route.
func (o *Orchestrator) refreshImport(ctx context.Context, old, next *types.Sandbox) (*types.Sandbox, error) {
	a, b := old.Import, next.Import
	if a == nil || !a.Imported || a.EverRan || a.Root == nil || b == nil || b.Root == nil || old.State != types.StatePaused ||
		old.APISecret != next.APISecret || old.ManifestKeyFingerprint != next.ManifestKeyFingerprint || old.Profile != next.Profile ||
		old.StableID() != next.StableID() || old.ResumeSource != next.ResumeSource || a.Origin != b.Origin || a.Cold != b.Cold ||
		a.Original != b.Original || !reflect.DeepEqual(a.Status, b.Status) {
		return nil, api.ErrAlreadyExists
	}
	r, t := *a.Root, *b.Root
	// A replay with a shorter lifetime cannot redirect the longer lease.
	if t.ExpiresAt == 0 || r.ExpiresAt != 0 && t.ExpiresAt >= r.ExpiresAt {
		r.Address, r.ExpiresAt = t.Address, t.ExpiresAt
	}
	t.Address, t.ExpiresAt = r.Address, r.ExpiresAt
	if !reflect.DeepEqual(r, t) {
		return nil, api.ErrAlreadyExists
	}
	// Preserve the frozen template kind and runtime. Only the locator of
	// this same Live publication follows an explicitly renewed route.
	id := old.TemplateID
	tmpl, err := types.ParseTemplateID(id)
	if err != nil {
		return nil, api.ErrAlreadyExists
	}
	if tmpl.Live() {
		prior, rt, err := livesource.ParseLocator(tmpl.Ref, tmpl.Kind == types.KindSnp)
		if err != nil || prior.ExportID != r.ExportID {
			return nil, api.ErrAlreadyExists
		}
		id, err = liveTemplateID(old.Profile, r.Route, rt)
		if err != nil {
			return nil, err
		}
	}
	if id == old.TemplateID && reflect.DeepEqual(r, *a.Root) {
		return old, nil
	}
	old = cloneSandbox(old)
	old.Import.Root = &r
	if err := o.st.RefreshImport(ctx, old, id); err != nil {
		return nil, err
	}
	o.cache(old)
	return old, nil
}
