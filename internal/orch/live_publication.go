package orch

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"github.com/kuasar-sandbox/orchestrator/internal/migrationtoken"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
)

type frozenLive struct {
	Source     types.ResumeSource       `json:"source"`
	Plan       artifact.LiveCheckpoint  `json:"plan"`
	Workspaces []workspace.FrozenStatus `json:"workspaces,omitempty"`
}
type liveDiskView struct {
	Disk   artifact.DiskV1         `json:"disk"`
	Report artifact.LiveDiskReport `json:"report"`
}

func (f frozenLive) view(kind, name string) (any, error) {
	if f.Plan.Version != 1 || !f.Source.Valid() || !f.Plan.Report.Live || !f.Plan.Report.Refs {
		return nil, api.ErrWorkspaceUnavailable
	}
	switch kind {
	case "whole":
		if err := f.Plan.Report.Validate(artifactRole(f.Source.Kind)); err != nil {
			return nil, err
		}
		return f.Plan.Report, nil
	case "sandbox":
		return f.Plan.SandboxReport()
	case "workspace":
		if !slices.ContainsFunc(f.Workspaces, func(d workspace.FrozenStatus) bool { return d.Name == name }) {
			return nil, api.ErrNotFound
		}
		disk, r, err := f.Plan.SelectDisk(name)
		if errors.Is(err, artifact.ErrDiskNotFound) {
			return nil, api.ErrNotFound
		}
		if err != nil || !r.Live {
			return nil, api.ErrWorkspaceConflict
		}
		return liveDiskView{disk, r}, nil
	}
	return nil, api.ErrBadRequest
}

func liveViewBytes(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if len(raw) > rtconfig.MaxPortableConfigBytes {
		return nil, migrationtoken.ErrTokenTooLarge
	}
	return raw, nil
}

func (o *Orchestrator) freezeLive(ctx context.Context, sb *types.Sandbox, row types.SandboxCheckpoint) (frozenLive, error) {
	var f frozenLive
	saved := cloneSandbox(sb)
	saved.ResumeSource = row.Source
	res, err := o.workspaceArchiveOperation(ctx, saved, "live-plan", row.ID)
	if err != nil {
		return f, err
	}
	if res.LivePlan == nil {
		return f, api.ErrWorkspaceUnavailable
	}
	f = frozenLive{Source: row.Source, Plan: *res.LivePlan}
	for _, w := range res.Entries {
		i := slices.IndexFunc(f.Plan.Disks, func(d artifact.LiveCheckpointDisk) bool { return d.Name == w.Name })
		if i < 0 {
			return f, api.ErrWorkspaceUnavailable
		}
		d := f.Plan.Disks[i]
		state := workspace.FrozenStatus{Name: d.Name, Mounts: w.Mounts, State: "attached"}
		if d.Unbound {
			state.State = "unattached"
		}
		if d.SizeBytes > 0 {
			state.SizeBytes = &d.SizeBytes
		}
		f.Workspaces = append(f.Workspaces, state)
	}
	if err := workspace.ValidateFrozen(f.Workspaces); err != nil {
		return f, err
	}
	return f, nil
}

func (o *Orchestrator) PublishCheckpoint(ctx context.Context, key, sid string, req api.LiveExportOptions) (any, error) {
	cfg := o.cfg.Checkpoint.LiveListen
	cfg.Defaults()
	if !cfg.Enabled || o.cfg.Cluster.NodeLink.Endpoint != "" {
		return nil, api.ErrWorkspaceUnavailable
	}
	if req.CheckpointID == "" || req.MaxSessions < 0 || req.MaxSessions > cfg.MaxSessionsPerCheckpoint || req.TTL < 0 || req.Disk != "" && req.ToTemplate {
		return nil, api.ErrBadRequest
	}
	ctx, end, err := o.workspaceOperation(ctx)
	if err != nil {
		return nil, err
	}
	defer end()
	sb, cp, p, err := o.liveCheckpoint(ctx, key, sid, req.CheckpointID, true)
	if err != nil {
		return nil, err
	}
	op := ctx
	if p.ExportID == "" {
		// Only first-time planning needs the files. Recheck after waiting
		// for the grant: another caller may have finished the plan.
		guard, unlock, err := o.lockLifecycleMutation(ctx, sid)
		if err != nil {
			return nil, err
		}
		current, saved, publication, err := o.liveCheckpoint(guard, key, sid, req.CheckpointID, true)
		if err != nil {
			unlock()
			return nil, err
		}
		if current.InstanceID != sb.InstanceID || saved.Source != cp.Source {
			unlock()
			return nil, api.ErrWorkspaceConflict
		}
		sb, cp, p = current, saved, publication
		var release func()
		op, release, err = retainSourceOperation(guard)
		unlock()
		if err != nil {
			return nil, err
		}
		defer release()
	}
	var f frozenLive
	if p.ExportID == "" {
		p.InstanceID = sb.InstanceID
		f, err = o.freezeLive(op, sb, *cp)
		if err != nil {
			return nil, err
		}
		p.Plan, err = json.Marshal(f)
		if err != nil {
			return nil, err
		}
	} else if p.InstanceID != sb.InstanceID || json.Unmarshal(p.Plan, &f) != nil || f.Source != cp.Source {
		return nil, api.ErrWorkspaceUnavailable
	}
	if f.Plan.Version != 1 {
		return nil, api.ErrWorkspaceUnavailable
	}
	previous := p
	p, err = p.Next(time.Now().UnixMilli(), req.TTL.Milliseconds(), req.MaxSessions, cfg.MaxSessionsPerCheckpoint)
	if err != nil {
		return nil, api.ErrWorkspaceConflict
	}
	route := livesource.Route{ExportID: p.ExportID, Address: cfg.AdvertisedAddr, ExpiresAt: p.ExpiresAt}
	if route.Validate() != nil {
		return nil, api.ErrWorkspaceUnavailable
	}
	result, err := o.issueLive(op, sb, f, req, route, p.MaxSessions)
	if err != nil {
		return nil, err
	}
	if previous.Generation == p.Generation && previous.ExpiresAt == p.ExpiresAt {
		err = o.st.ConfirmLive(op, previous, cp.Source)
	} else {
		err = o.st.PublishLive(op, p, cp.Source)
	}
	if err != nil {
		if errors.Is(err, store.ErrLiveStale) {
			return nil, api.ErrWorkspaceConflict
		}
		return nil, err
	}
	return result, nil
}

func (o *Orchestrator) issueLive(ctx context.Context, sb *types.Sandbox, f frozenLive, req api.LiveExportOptions, route livesource.Route, limit int) (any, error) {
	out := types.LiveResult{Address: route.Address, ExpiresAt: types.LiveTime(route.ExpiresAt), MaxSessions: limit}
	view := "whole"
	if req.Disk != "" {
		view = "workspace"
	}
	v, err := f.view(view, req.Disk)
	if err != nil {
		return nil, err
	}
	if _, err = liveViewBytes(v); err != nil {
		return nil, err
	}
	if disk, ok := v.(liveDiskView); ok {
		_, material, err := migrationKeyMaterial(ctx, store.KeyPair{APISecret: sb.APISecret, ManifestKey: sb.ManifestKey, ManifestKeyFingerprint: sb.ManifestKeyFingerprint})
		if err != nil {
			return nil, err
		}
		out.Result, err = migrationtoken.SealLiveWorkspace(ctx, material, migrationtoken.LiveWorkspace{Kind: "live-workspace", Version: 1, Disk: disk.Disk, Source: livesource.Source{Route: route, DiskName: req.Disk}})
		if err != nil {
			return nil, err
		}
		return types.LiveWorkspaceResult{LiveResult: out, LiveDiskReport: disk.Report}, nil
	}
	report := f.Plan.Report
	source := livesource.Source{Route: route, Refs: report.LiveRefs}
	resume := types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: report.SandboxRef}
	var rt manifest.RuntimeIdentity
	if report.SnapshotRef != "" {
		root, err := livesource.Object(report.SnapshotRef)
		if err != nil || root.Runtime.IsZero() {
			return nil, api.ErrWorkspaceUnavailable
		}
		rt = root.Runtime
		resume = types.ResumeSource{Kind: types.ResumeSourceSnapshot, Ref: report.SnapshotRef, SandboxRef: report.SandboxRef}
		e, err := f.Plan.SandboxReport()
		if err != nil {
			return nil, err
		}
		if _, err = liveViewBytes(e); err != nil {
			return nil, err
		}
		for _, raw := range e.LiveRefs {
			i, ok := slices.BinarySearch(source.Refs, raw)
			if !ok {
				return nil, api.ErrWorkspaceUnavailable
			}
			source.SandboxIndexes = append(source.SandboxIndexes, i)
		}
	}
	if !req.ToTemplate {
		// Use the frozen disk recipes, not the current workspace plan. Store
		// positions only, so a receiver can request E and the named layers in
		// one fixed FD inventory without duplicating object IDs in the token.
		members := source.SandboxRefs()
		for _, w := range f.Workspaces {
			if w.State != "attached" {
				continue
			}
			_, disk, err := f.Plan.SelectDisk(w.Name)
			if err != nil {
				return nil, err
			}
			for _, ref := range disk.LiveRefs {
				i, ok := slices.BinarySearch(members, ref)
				if !ok {
					return nil, api.ErrWorkspaceUnavailable
				}
				if source.WorkspaceIndexes == nil {
					source.WorkspaceIndexes = make(map[string][]int)
				}
				source.WorkspaceIndexes[w.Name] = append(source.WorkspaceIndexes[w.Name], i)
			}
		}
	}
	if err = source.CheckRoots(report.SnapshotRef, report.SandboxRef, rt.Digest); err != nil {
		return nil, err
	}
	if req.ToTemplate {
		out.Result, err = liveTemplateID(sb.Profile, route, rt)
	} else {
		out.Result, err = o.mintVersionedToken(ctx, sb, resume, &source, f.Workspaces, 2)
	}
	if err != nil {
		return nil, err
	}
	return types.LiveExportResult{LiveResult: out, LivePublishReport: report}, nil
}

// A Live-derived template must select this publication, including its
// current kind, deadline and runtime, on both issuance paths.
func liveTemplateID(profile types.Profile, route livesource.Route, rt manifest.RuntimeIdentity) (string, error) {
	locator, err := route.Locator(rt)
	if err != nil {
		return "", err
	}
	kind := types.KindSbx
	if !rt.IsZero() {
		kind = types.KindSnp
	}
	id := types.TemplateID{Profile: profile, Kind: kind, Ref: locator}.String()
	if len(id) > types.MaxTemplateIDBytes {
		return "", migrationtoken.ErrTokenTooLarge
	}
	_, err = types.ParseTemplateID(id)
	return id, err
}

// An existing publication is an immutable plan. Reads need no file grant.
// Both mutations fence the selected instance, source, revision and deletion
// at commit so a concurrent upload cannot stall renewal or withdrawal.
func (o *Orchestrator) liveCheckpoint(ctx context.Context, key, sid, cid string, withPlan bool) (*types.Sandbox, *types.SandboxCheckpoint, store.LivePublication, error) {
	var p store.LivePublication
	sb, err := o.Get(ctx, sid, key)
	if err != nil {
		return nil, nil, p, err
	}
	if sb.State == types.StateDeleting {
		return nil, nil, p, api.ErrNotFound
	}
	cp, err := o.st.Checkpoint(ctx, sid, cid)
	if err != nil {
		return nil, nil, p, err
	}
	if cp == nil {
		return nil, nil, p, api.ErrNotFound
	}
	p, err = o.st.LivePublication(ctx, sid, cid, withPlan)
	if err == nil && p.ExportID != "" && p.InstanceID != sb.InstanceID {
		err = api.ErrNotFound
	}
	return sb, cp, p, err
}

func (o *Orchestrator) WithdrawCheckpoint(ctx context.Context, key, sid, cid string) error {
	_, cp, p, err := o.liveCheckpoint(ctx, key, sid, cid, false)
	if err != nil || p.ExportID == "" || p.Withdrawn {
		return err
	}
	if err = o.st.WithdrawLive(ctx, p, cp.Source); errors.Is(err, store.ErrLiveStale) {
		return api.ErrWorkspaceConflict
	}
	return err
}
