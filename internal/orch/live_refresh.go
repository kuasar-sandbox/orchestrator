package orch

import (
	"context"
	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"reflect"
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
	r.Address = t.Address
	if r.ExpiresAt != 0 && (t.ExpiresAt == 0 || t.ExpiresAt > r.ExpiresAt) {
		r.ExpiresAt = t.ExpiresAt
	}
	t.ExpiresAt = r.ExpiresAt
	if !reflect.DeepEqual(r, t) {
		return nil, api.ErrAlreadyExists
	}
	if reflect.DeepEqual(r, *a.Root) {
		return old, nil
	}
	a.Root = &r
	if err := o.st.SaveImport(ctx, old); err != nil {
		return nil, err
	}
	o.cache(old)
	return old, nil
}
