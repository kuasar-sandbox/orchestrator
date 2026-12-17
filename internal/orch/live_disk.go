package orch

import (
	"context"
	"errors"
	"os"
	"slices"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	"github.com/kuasar-sandbox/orchestrator/internal/workspacedisk"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
)

// Each selected disk has a receiver-local name. The authenticated graph stays
// unmodified so the entire source response can be checked before handing off.
func newLiveDisk(name string, d rtconfig.DiskV1, src livesource.Source, loc rtconfig.RefLocations) (types.LiveDiskBinding, error) {
	if src.Expired(time.Now().UnixMilli()) {
		return types.LiveDiskBinding{}, api.ErrWorkspaceConflict
	}
	return types.LiveDiskBinding{Name: name, Alias: "d" + ctl.NewBindAttemptID(), Disk: d, Source: src, Locations: loc}, nil
}
func scopedLiveDisk(b types.LiveDiskBinding) rtconfig.DiskV1 {
	d := b.Disk
	scope := func(raw string) string {
		r, err := manifest.ParseBaseRef(raw)
		if err != nil || r.Scheme != manifest.RefSchemeLive {
			return raw
		}
		r.Source = b.Alias
		return r.String()
	}
	d.Base = scope(d.Base)
	d.BaseFromRefs = slices.Clone(d.BaseFromRefs)
	for i, raw := range d.BaseFromRefs {
		d.BaseFromRefs[i] = scope(raw)
	}
	return d
}
func liveBindRequest(b types.LiveDiskBinding) ctl.BindDiskRequest {
	return ctl.BindDiskRequest{SlotName: b.Name, Disk: scopedLiveDisk(b), RefLocations: b.Locations, ExpectedRunID: b.Run, AttemptID: b.Attempt, LiveFrom: []ctl.LiveBindSource{{Source: b.Alias, FDIndex: new(uint32)}}}
}

func (o *Orchestrator) saveLiveDisks(ctx context.Context, sb *types.Sandbox) error {
	if err := o.st.SaveImport(ctx, sb); err != nil {
		return err
	}
	o.cache(sb)
	return nil
}

// Caller holds the lifecycle lock. An acknowledgement timeout does not imply
// rollback. Only the same owner can confirm commit or fence a late transfer.
func (o *Orchestrator) reconcileLiveDisks(ctx context.Context, sb *types.Sandbox) error {
	return o.reconcileLiveDiskBindings(ctx, sb, "")
}

// A new attach only needs the outcome of a previous bind to the same slot.
// Whole-sandbox operations pass the empty name to reconcile every disk.
func (o *Orchestrator) reconcileLiveDiskBindings(ctx context.Context, sb *types.Sandbox, name string) error {
	if sb.Import == nil {
		return nil
	}
	for i := len(sb.Import.Disks) - 1; i >= 0; i-- {
		d := sb.Import.Disks[i]
		if !d.Pending || name != "" && d.Name != name {
			continue
		}
		if d.Run != sb.RunID || sb.State != types.StateRunning {
			return api.ErrWorkspaceConflict
		}
		probe, cancel := context.WithTimeout(ctx, time.Second)
		err := ctl.ReconcileLiveDisk(probe, o.diskSocket(sb), liveBindRequest(d))
		cancel()
		switch {
		case err == nil:
			sb.Import.Disks[i].Pending = false
		case errors.Is(err, ctl.ErrDiskNotFound):
			sb.Import.Disks = slices.Delete(sb.Import.Disks, i, i+1)
		default:
			return api.ErrWorkspaceUnavailable
		}
		if err = o.saveLiveDisks(ctx, sb); err != nil {
			return err
		}
	}
	return nil
}

// Work on the detached Reset row. Only CommitSandboxReset may publish the
// result, alongside the recovered E. Never ask a new run to reconcile an
// attempt belonging to its predecessor or send it another descriptor.
func (o *Orchestrator) reconcileResetLiveDisks(ctx context.Context, sb *types.Sandbox, source types.ResumeSource) error {
	if sb.Import == nil {
		return nil
	}
	for i := len(sb.Import.Disks) - 1; i >= 0; i-- {
		disk := sb.Import.Disks[i]
		// At first Create the receiver is staged before the VM starts.
		// A saved empty slot still needs a subsequent BindDisk. If the
		// launch died between binds, only the recovered E knows which won.
		initial := !sb.Import.EverRan && disk.Attempt == "" && disk.Run == "" && !disk.Pending
		if !initial && !disk.Pending {
			continue
		}
		if disk.Pending && (disk.Run == "" || disk.Run != sb.DeadRunID) {
			return api.ErrWorkspaceConflict
		}
		dir, err := o.ownedLocalArtifactDir(sb, source)
		if err != nil {
			return err
		}
		bind := ctl.BindDiskRequest{SlotName: disk.Name, Disk: scopedLiveDisk(disk)}
		if disk.Pending {
			bind = liveBindRequest(disk)
			bind.ReconcileOnly = true
		}
		result, err := o.callWorkspaceStorage(ctx, sb.ManifestKey, workspacedisk.Request{
			Operation: "reset-live-bind", SourceDir: dir, Source: checkpointFile(source.Ref),
			ManifestConfig: o.cfg.ManifestConfig, ResetBind: &bind,
		})
		if err != nil {
			return err
		}
		if len(result.States) != 1 || result.States[0].Name != disk.Name {
			return api.ErrWorkspaceConflict
		}
		switch result.States[0].State {
		case "unbound":
			if initial {
				for j := range sb.WorkspacePlan {
					p := &sb.WorkspacePlan[j]
					if p.Name == disk.Name {
						p.Disk, p.RefLocations, p.AuthorizeLayers = nil, nil, false
					}
				}
			}
			sb.Import.Disks = slices.Delete(sb.Import.Disks, i, i+1)
		case "ready":
			sb.Import.Disks[i].Pending = false
		default:
			return api.ErrWorkspaceConflict
		}
	}
	return nil
}

func (o *Orchestrator) attachLive(ctx context.Context, sb *types.Sandbox, entry workspace.Prepared, d rtconfig.DiskV1, src livesource.Source, loc rtconfig.RefLocations) error {
	if sb.Import != nil {
		for _, saved := range sb.Import.Disks {
			if saved.Name != entry.Name {
				continue
			}
			if saved.Attempt == "" || saved.Source.ExportID != src.ExportID || saved.Source.DiskName != src.DiskName || saved.Disk.Identity() != d.Identity() {
				return api.ErrWorkspaceConflict
			}
			// Live workspace tokens carry an explicit size. Disk identity
			// omits it, and this path does not call the runtime again.
			if d.Size != nil && (saved.Disk.Size == nil || *saved.Disk.Size != *d.Size) {
				return api.ErrWorkspaceConflict
			}
			return o.drainWorkspace(ctx, sb, entry)
		}
	}
	b, err := newLiveDisk(entry.Name, d, src, loc)
	if err != nil {
		return err
	}
	if d.Size != nil {
		size, err := o.unboundSlotSize(ctx, sb, entry.Name)
		if err != nil {
			return err
		}
		if size != nil && *size != *d.Size {
			return api.ErrWorkspaceConflict
		}
	}
	b.Attempt, b.Run, b.Pending = ctl.NewBindAttemptID(), sb.RunID, true
	conn, report, err := o.dialLive(ctx, sb, liveInput{source: src, view: "workspace", disk: &b})
	if err != nil {
		return err
	}
	defer conn.Close()
	if err = checkLiveDisk(report, &b); err != nil {
		return err
	}
	file, err := conn.File()
	if err != nil {
		return err
	}
	defer file.Close()
	if sb.Import == nil {
		sb.Import = &types.ImportState{EverRan: true}
	}
	index := len(sb.Import.Disks)
	sb.Import.Disks = append(sb.Import.Disks, b)
	if err = o.saveLiveDisks(ctx, sb); err != nil {
		return err
	}
	if err = ctl.BindDiskWithFiles(ctx, o.diskSocket(sb), liveBindRequest(b), []*os.File{file}); err != nil {
		if e := o.reconcileLiveDiskBindings(ctx, sb, entry.Name); e != nil {
			return e
		}
		if len(sb.Import.Disks) == index {
			return err
		}
	} else {
		sb.Import.Disks[index].Pending = false
		if err = o.saveLiveDisks(ctx, sb); err != nil {
			return err
		}
	}
	return o.drainWorkspace(ctx, sb, entry)
}
