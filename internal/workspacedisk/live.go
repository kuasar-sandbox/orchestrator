package workspacedisk

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

// Run the receiver under the same tenant-scoped helper as ordinary disk
// operations. Closing this handle never terminates a ready independent holder.
func liveStorage(ctx context.Context, req Request, key string) (out Result, retErr error) {
	if req.SandboxID == "" || !filepath.IsAbs(req.SourceDir) || len(req.LiveRefs) == 0 {
		return out, ErrSelection
	}
	if req.Operation == "live-status" {
		if _, err := os.Stat(filepath.Join(req.SourceDir, ".holder")); os.IsNotExist(err) {
			out.LiveStatus = &artifact.LiveReadiness{NeedsSource: true}
			return out, nil
		} else if err != nil {
			return out, err
		}
	}
	s, err := StorageContext(ctx, req.ManifestConfig, key)
	if err != nil {
		return out, err
	}
	defer func() { retErr = errors.Join(retErr, s.Close()) }()
	if req.Operation == "live-status" {
		value, err := s.LiveCheckpointStatus(ctx, req.SourceDir, req.SandboxID, req.LiveRefs)
		out.LiveStatus = &value
		return out, err
	}
	if req.DataFD < 3 || !filepath.IsAbs(req.HolderExecutable) {
		return out, ErrSelection
	}
	file := os.NewFile(uintptr(req.DataFD), "live-input")
	if file == nil {
		return out, ErrSelection
	}
	defer file.Close()
	opts := artifact.LiveOptions{Directory: req.SourceDir, Owner: req.SandboxID, Mode: req.Mode, Executable: req.HolderExecutable, EnableCheckpoint: true, Refs: req.LiveRefs, RequiredRefs: req.LiveRefs,
		Inputs: []live.Input{{Source: req.Name, Endpoint: live.Endpoint{Network: "fd", FD: req.DataFD}}}, Files: map[int]*os.File{req.DataFD: file}}
	owner, err := s.NewLiveOwner(ctx, opts)
	if err != nil {
		return out, err
	}
	return out, owner.Close()
}

// The normal reset launcher opens bare storage. A run with received roots
// or hot-attached disks needs its checkpoint-scoped Live access first.
func resetLiveStorage(ctx context.Context, req Request, key string) (out Result, retErr error) {
	if !filepath.IsAbs(req.SourceDir) || req.ResetRun == nil || req.ResetRun.Validate() != nil || req.ResetID == "" {
		return out, ErrSelection
	}
	base, err := StorageContext(ctx, req.ManifestConfig, key)
	if err != nil {
		return out, err
	}
	defer func() { retErr = errors.Join(retErr, base.Close()) }()
	storage, access, err := base.OpenCheckpointLiveAccess(ctx, req.SourceDir)
	if err != nil {
		return out, err
	}
	if access != nil {
		defer func() { retErr = errors.Join(retErr, access.Close()) }()
	}
	out.ResetRef, err = storage.ResetCurrentDisks(ctx, req.SourceDir, *req.ResetRun, req.ResetID)
	return out, err
}

// Reset has fenced the old run. Its recovered E is now the authority for
// both initial choices and hot binds. Recover the same private source
// identity that the runner pinned in SlotBinding.
func (a *workspaceArchive) resetLiveBind(ctx context.Context, req *ctl.BindDiskRequest) (ctl.DiskState, error) {
	var result ctl.DiskState
	if req == nil || req.SlotName == "" || req.Disk.Size == nil || !req.IsLive() {
		return result, ErrSelection
	}
	if req.ReconcileOnly {
		if req.ValidateLive(0) != nil || len(req.LiveFrom) != 1 {
			return result, ErrSelection
		}
	} else if req.AttemptID != "" || req.ExpectedRunID != "" || len(req.LiveFrom) != 0 {
		return result, ErrSelection
	}
	for _, d := range a.config.Boot.Disks {
		if d.Name != req.SlotName {
			continue
		}
		result.Name = d.Name
		if d.Slot == nil {
			// Inline Create disks are already part of the boot layout.
			if req.ReconcileOnly {
				return result, artifact.ErrDiskLayout
			}
			result.State = "ready"
			return result, nil
		}
		if d.Unbound() {
			result.State = "unbound"
			return result, nil
		}
		if d.Binding.SizeBytes != *req.Disk.Size {
			return result, artifact.ErrDiskLayout
		}
		// Create staged its aliases at the checkpoint root. Only hot
		// attempts use a separate owner in the attempt directory.
		access := a.storage
		if req.ReconcileOnly {
			owner, err := a.base.OpenLiveCheckpoint(ctx, filepath.Join(a.dir, ".live", "binds", req.AttemptID))
			if err != nil {
				return result, err
			}
			defer owner.Close()
			if _, ok := owner.BindingID(req.LiveFrom[0].Source); !ok {
				return result, artifact.ErrDiskLayout
			}
			access = a.base.WithLiveOwner(owner)
		}
		var err error
		disk := req.Disk
		disk.BaseFromRefs = slices.Clone(disk.BaseFromRefs)
		if disk.Base, err = access.ScopeLiveRef(disk.Base); err != nil {
			return result, err
		}
		for i, raw := range disk.BaseFromRefs {
			if disk.BaseFromRefs[i], err = access.ScopeLiveRef(raw); err != nil {
				return result, err
			}
		}
		if d.Binding.SourceID != disk.Identity() {
			return result, artifact.ErrDiskLayout
		}
		result.State = "ready"
		return result, nil
	}
	return result, artifact.ErrDiskLayout
}

// PortableArtifactRefs enumerates the disk dependencies of a frozen E for
// launch preparation and for receiver selection after checkpoint replacement.
func PortableArtifactRefs(cfg *rtconfig.PortableSandboxConfig) []string {
	if cfg == nil {
		return nil
	}
	refs := make([]string, 0)
	appendRoot := func(root rtconfig.PortableRootConfig) {
		if root.Base != "" && root.Base != "self" {
			refs = append(refs, root.Base)
		}
		refs = append(refs, root.BaseFromRefs...)
		if root.Overlay != nil {
			if root.Overlay.Base != "" && root.Overlay.Base != "self" {
				refs = append(refs, root.Overlay.Base)
			}
			refs = append(refs, root.Overlay.BaseFromRefs...)
		}
	}
	appendRoot(cfg.Boot.Root)
	for i := range cfg.Boot.Disks {
		appendRoot(cfg.Boot.Disks[i].PortableRootConfig)
	}
	return refs
}

// liveDependencies reads the selected E and, for a local memory successor,
// the S descriptor only. Never probe payloads to discover the keep set.
func (a *workspaceArchive) liveDependencies(ctx context.Context, name, snap string) ([]string, error) {
	var refs []string
	if name != "" {
		if !slices.ContainsFunc(workspace.Captured(a.config), func(e workspace.Entry) bool { return e.Name == name }) {
			return nil, artifact.ErrDiskNotFound
		}
		for _, disk := range a.config.Boot.Disks {
			if disk.Name == name {
				if disk.Unbound() {
					return nil, artifact.ErrDiskUnbound
				}
				refs = append(refs, disk.Base)
				refs = append(refs, disk.BaseFromRefs...)
				if disk.Overlay != nil {
					refs = append(refs, disk.Overlay.Base)
					refs = append(refs, disk.Overlay.BaseFromRefs...)
				}
				break
			}
		}
	} else {
		refs = PortableArtifactRefs(a.config)
		if snap != "" {
			r, err := manifest.ParseRef(snap)
			if err != nil || r.Scheme != manifest.RefSchemeFile || r.Location != "" {
				return nil, ErrSelection
			}
			stream, err := OpenLayer(ctx, a.storage, r.Base(), a.dir, a.locations)
			if err != nil {
				return nil, err
			}
			raw, err := snapshotfile.ReadConfig(ctx, stream)
			if err = errors.Join(err, stream.Close()); err != nil {
				return nil, err
			}
			cfg, err := snapshot.ParseConfig(raw)
			if err != nil {
				return nil, err
			}
			refs = append(refs, cfg.FromRefs...)
		}
	}
	// A capture can name a private binding instead of the original unqualified
	// source. Independently attached disks have their own receiver and lifetime.
	var root, cold string
	if owner := a.storage.LiveOwner(); owner != nil {
		if id, ok := owner.BindingID(""); ok {
			root = "b" + id
		}
		if id, ok := owner.BindingID(types.LiveColdAlias); ok {
			cold = "b" + id
		}
	}
	var liveRefs []string
	for _, raw := range refs {
		if !strings.HasPrefix(raw, "live://") {
			continue
		}
		ref, err := manifest.ParseRef(raw)
		if err != nil {
			return nil, err
		}
		if ref.Source != "" && ref.Source != root && ref.Source != cold {
			if name != "" {
				return nil, ErrSelection
			}
			if _, err = a.storage.ScopeLiveRef(raw); err != nil {
				return nil, err
			}
			continue
		}
		liveRefs = append(liveRefs, ref.Service().String())
	}
	slices.Sort(liveRefs)
	return slices.Compact(liveRefs), nil
}
