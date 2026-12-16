package orch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"

	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"github.com/kuasar-sandbox/orchestrator/internal/nodepath"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	"github.com/kuasar-sandbox/orchestrator/internal/workspacedisk"
	"github.com/kuasar-sandbox/orchestrator/internal/workspaceprobe"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
)

func (o *Orchestrator) workspaceDiskOptions(sb *types.Sandbox) workspacedisk.Options {
	return workspacedisk.Options{APISecret: sb.APISecret, ManifestKey: sb.ManifestKey, ManifestConfig: o.cfg.ManifestConfig, DefaultTemplate: o.cfg.Sandbox.Boot.WorkspaceDiffTemplate, RefLocationParent: o.cfg.Checkpoint.Remote.RefLocationParent}
}

func (o *Orchestrator) resolveWorkspaceDisk(ctx context.Context, sb *types.Sandbox, raw json.RawMessage, live **livesource.Source) (rtconfig.DiskV1, rtconfig.RefLocations, error) {
	opts := o.workspaceDiskOptions(sb)
	opts.LiveSource = live
	d, l, check, err := workspacedisk.PlanContext(ctx, raw, opts)
	if err == nil && check {
		err = o.authorizeWorkspaceLayers(ctx, sb, d, l)
	}

	switch {
	case errors.Is(err, workspacedisk.ErrSelection):
		err = api.ErrBadRequest
	case errors.Is(err, workspacedisk.ErrUnauthorized):
		err = api.ErrNotAllowed
	}
	return d, l, err
}

func (o *Orchestrator) authorizeWorkspaceLayers(ctx context.Context, sb *types.Sandbox, disk rtconfig.DiskV1, locations rtconfig.RefLocations) error {
	_, err := o.callWorkspaceStorage(ctx, sb.ManifestKey, workspacedisk.Request{Operation: "authorize", ManifestConfig: o.cfg.ManifestConfig, Disk: &disk, Locations: locations})
	return err
}

func (o *Orchestrator) diskSocket(sb *types.Sandbox) string {
	return filepath.Join(nodepath.SandboxRunDir(o.cfg.Paths.RunRoot, sb.ID), "ctl.sock")
}

type workspaceAttachKey struct {
	parent, name string
}

func (o *Orchestrator) bindWorkspaceDisk(ctx context.Context, sb *types.Sandbox, entry workspace.Prepared, d rtconfig.DiskV1, locations rtconfig.RefLocations) error {
	if err := ctl.BindDisk(ctx, o.diskSocket(sb), ctl.BindDiskRequest{SlotName: entry.Name, Disk: d, RefLocations: locations}); err != nil {
		return err
	}
	return o.drainWorkspace(ctx, sb, entry)
}
func (o *Orchestrator) drainWorkspace(ctx context.Context, sb *types.Sandbox, entry workspace.Prepared) error {
	targets := make([]string, 0, len(entry.Mounts))
	for _, mount := range entry.Mounts {
		targets = append(targets, mount.Path)
	}
	return workspaceprobe.Drain(ctx, o.executables.SandboxCtl(), nodepath.SandboxRunRoot(o.cfg.Paths.RunRoot), sb.ID, targets)
}

func workspaceDeclared(sb *types.Sandbox, name string) bool {
	for _, entry := range sb.WorkspacePlan {
		if entry.Name == name {
			return true
		}
	}
	return false
}

// Only the owner knows whether the target is still an unbound fixed slot.
// Workspace metadata deliberately carries presentation, not device geometry.
func (o *Orchestrator) workspaceSlotDefault(ctx context.Context, sb *types.Sandbox, name string) (rtconfig.DiskV1, error) {
	size, err := o.unboundSlotSize(ctx, sb, name)
	if err != nil {
		return rtconfig.DiskV1{}, err
	}
	if size == nil {
		return rtconfig.DiskV1{}, fmt.Errorf("%w: workspace %q requires a template or an explicit disk size", api.ErrBadRequest, name)
	}
	selected, err := (workspace.Prepared{Name: name, DefaultFromSlot: true}).ResolveDefault(*size)
	if err != nil {
		return rtconfig.DiskV1{}, fmt.Errorf("%w: %v", api.ErrBadRequest, err)
	}
	return *selected.Disk, nil
}

// A nil size is a dynamic slot. The owner rechecks the inventory at bind.
func (o *Orchestrator) unboundSlotSize(ctx context.Context, sb *types.Sandbox, name string) (*int64, error) {
	report, err := ctl.ListDataDisks(ctx, o.diskSocket(sb))
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, api.ErrWorkspaceUnavailable
	}
	for _, slot := range report.Disks {
		if slot.Name != name {
			continue
		}
		if slot.State != "unbound" {
			return nil, api.ErrWorkspaceConflict
		}
		return slot.SizeBytes, nil
	}
	return nil, api.ErrWorkspaceConflict
}

func (o *Orchestrator) AttachWorkspace(ctx context.Context, id, apiKey, name string, input json.RawMessage) error {
	ctx, finish, err := o.workspaceOperation(ctx)
	if err != nil {
		return err
	}
	defer finish()
	unlock := o.lifecycle.Lock(id)
	defer unlock()
	sb, err := o.st.Get(ctx, id)
	if err != nil {
		return err
	}
	if !ownsSandbox(sb, apiKey) {
		return api.ErrNotFound
	}
	i := slices.IndexFunc(sb.WorkspacePlan, func(entry workspace.Prepared) bool { return entry.Name == name })
	if i < 0 {
		return api.ErrNotFound
	}
	if sb.State != types.StateRunning {
		return api.ErrWorkspaceConflict
	}

	if err := o.reconcileLiveDiskBindings(ctx, sb, name); err != nil {
		return err
	}
	var live *livesource.Source
	var fields map[string]json.RawMessage
	if json.Unmarshal(input, &fields) != nil || fields == nil {
		return api.ErrBadRequest
	}
	var d rtconfig.DiskV1
	var locations rtconfig.RefLocations
	if len(fields) == 0 {
		fixed, err := o.st.WorkspaceDefault(ctx, id, sb.InstanceID, name, nil)
		if errors.Is(err, store.ErrWorkspaceUnavailable) {
			return api.ErrWorkspaceConflict
		}
		if err != nil {
			return err
		}
		if fixed == nil {
			d, locations, err = o.resolveWorkspaceDisk(ctx, sb, input, &live)
			if errors.Is(err, workspacedisk.ErrDefaultNeedsSlot) {
				d, err = o.workspaceSlotDefault(ctx, sb, name)
			}
			if err != nil {
				return err
			}
			fixed, err = o.st.WorkspaceDefault(ctx, id, sb.InstanceID, name, &store.WorkspaceDefault{Disk: d, Locations: locations})
			if errors.Is(err, store.ErrWorkspaceUnavailable) {
				return api.ErrWorkspaceConflict
			}
			if err != nil {
				return err
			}
		}
		d, locations = fixed.Disk, fixed.Locations
	} else {
		d, locations, err = o.resolveWorkspaceDisk(ctx, sb, input, &live)
		if err != nil {
			return err
		}
	}
	key := workspaceAttachKey{sb.InstanceID, name}
	o.workspaceAttaches.Store(key, struct{}{})
	defer o.workspaceAttaches.Delete(key)
	if live != nil {
		err = o.attachLive(ctx, sb, sb.WorkspacePlan[i], d, *live, locations)
	} else {
		err = o.bindWorkspaceDisk(ctx, sb, sb.WorkspacePlan[i], d, locations)
	}
	if errors.Is(err, api.ErrWorkspaceConflict) || errors.Is(err, api.ErrNotAllowed) || errors.Is(err, api.ErrBadRequest) {
		return err
	}
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	switch {
	case errors.Is(err, ctl.ErrDiskPermission):
		return api.ErrNotAllowed
	case errors.Is(err, ctl.ErrDiskInvalid):
		return api.ErrBadRequest
	case errors.Is(err, ctl.ErrDiskCapacity), errors.Is(err, ctl.ErrDiskUnsupported), errors.Is(err, ctl.ErrDiskConflict):
		return api.ErrWorkspaceConflict
	default:
		return api.ErrWorkspaceUnavailable
	}
}

func (o *Orchestrator) ListWorkspaces(ctx context.Context, id, apiKey string) (api.WorkspaceList, error) {
	var out api.WorkspaceList
	ctx, finish, err := o.workspaceOperation(ctx)
	if err != nil {
		return out, err
	}
	defer finish()
	sb, err := o.st.Get(ctx, id)
	if err != nil {
		return out, err
	}
	if !ownsSandbox(sb, apiKey) {
		return out, api.ErrNotFound
	}
	var disks []ctl.DiskState
	out.Workspaces = []api.WorkspaceStatus{}
	switch sb.State {
	case types.StateRunning:
		if len(sb.WorkspacePlan) == 0 {
			return out, nil
		}
		report, err := ctl.ListDataDisks(ctx, o.diskSocket(sb))
		if err != nil {
			if ctx.Err() != nil {
				return out, ctx.Err()
			}
			return out, api.ErrWorkspaceUnavailable
		}
		// The read may overlap a pause, delete or replacement. Validate the
		// original parent before returning mount paths and capacity.
		current, err := o.st.Get(ctx, id)
		if err != nil {
			return out, err
		}
		if !ownsSandbox(current, apiKey) || sb.InstanceID != current.InstanceID {
			return out, api.ErrNotFound
		}
		if current.State != types.StateRunning {
			return out, api.ErrWorkspaceUnavailable
		}
		disks = report.Disks
	case types.StatePaused:
		// Imported and legacy rows may only carry the resolved view in their E.
		guard, unlock, err := o.lockLifecycleMutation(ctx, id)
		if err != nil {
			return out, err
		}
		defer unlock()
		current, err := o.st.Get(guard, id)
		if err != nil {
			return out, err
		}
		if !ownsSandbox(current, apiKey) || current.InstanceID != sb.InstanceID {
			return out, api.ErrNotFound
		}
		if current.State != types.StatePaused || !current.ResumeSource.Valid() {
			return out, api.ErrWorkspaceUnavailable
		}
		sb = current
		if sb.Import != nil && sb.Import.Imported && !sb.Import.EverRan {
			for _, d := range sb.Import.Status {
				out.Workspaces = append(out.Workspaces, api.WorkspaceStatus{Name: d.Name, State: d.State, Mounts: d.Mounts, SizeBytes: d.SizeBytes})
			}
			return out, nil
		}
		result, err := o.workspaceArchiveOperation(guard, sb, "list", "")
		if err != nil {
			return out, err
		}
		sb.WorkspacePlan = nil
		for _, e := range result.Entries {
			sb.WorkspacePlan = append(sb.WorkspacePlan, workspace.Prepared{Name: e.Name, Mounts: e.Mounts})
		}
		disks = result.States
	default:
		return out, api.ErrWorkspaceUnavailable
	}
	for _, decl := range sb.WorkspacePlan {
		i := slices.IndexFunc(disks, func(d ctl.DiskState) bool { return d.Name == decl.Name })
		if i < 0 {
			return out, api.ErrWorkspaceUnavailable
		}
		d := disks[i]
		s := api.WorkspaceStatus{Name: decl.Name, Mounts: decl.Mounts, SizeBytes: d.SizeBytes}
		switch d.State {
		case "unbound":
			s.State = "unattached"
		case "ready":
			s.State = "attached"
			if _, active := o.workspaceAttaches.Load(workspaceAttachKey{sb.InstanceID, decl.Name}); active && sb.State == types.StateRunning {
				s.State = "attaching"
			}
		default:
			return out, api.ErrWorkspaceUnavailable
		}
		out.Workspaces = append(out.Workspaces, s)
	}
	return out, nil
}
