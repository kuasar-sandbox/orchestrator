package workspacedisk

import (
	"context"
	"errors"
	"io"
	"path/filepath"
	"slices"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/orchestrator/internal/migrationtoken"
	"github.com/kuasar-sandbox/orchestrator/internal/reflocation"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

type workspaceArchive struct {
	base       *artifact.ProcessStorage
	live       io.Closer
	storage    *artifact.ProcessStorage
	root       fetch.Stream
	ref        string
	parent     string
	dir        string
	locations  rtconfig.RefLocations
	config     *rtconfig.PortableSandboxConfig
	checkpoint *sandboxfile.Checkpoint
}

func (a *workspaceArchive) close() error {
	return errors.Join(a.root.Close(), a.release())
}
func (a *workspaceArchive) release() error {
	var e error
	if a.live != nil {
		e = a.live.Close()
	}
	return errors.Join(e, a.base.Close())
}

// The row's E reference is committed together with its S. Select it directly
// so listing and publishing never fetch guest memory, even from an S/E pair.
func openArchive(ctx context.Context, req Request, key string) (_ *workspaceArchive, retErr error) {
	a := &workspaceArchive{ref: req.Source, dir: req.SourceDir, parent: req.RefLocationParent, locations: rtconfig.RefLocations{}}
	add := func(ref string) error {
		return AddLocation(a.locations, req.RefLocationParent, ref)
	}
	if err := add(a.ref); err != nil {
		return nil, err
	}
	st, err := StorageContext(ctx, req.ManifestConfig, key)
	if err != nil {
		return nil, err
	}
	a.base = st
	defer func() {
		if retErr != nil {
			_ = a.release()
		}
	}()
	a.storage, a.live, err = st.OpenCheckpointLiveAccess(ctx, req.SourceDir)
	if err != nil {
		return nil, err
	}
	r, err := manifest.ParseBaseRef(a.ref)
	if err != nil {
		return nil, err
	}
	if r.Scheme == manifest.RefSchemeLive {
		a.root, a.storage, err = a.storage.OpenLive(ctx, r)
	} else {
		a.root, err = OpenLayer(ctx, a.storage, r, a.dir, a.locations)
	}
	if err != nil {
		return nil, err
	}
	defer func() {
		if retErr != nil {
			_ = a.root.Close()
		}
	}()
	if opened, ok := a.root.(*artifact.OpenedFile); ok {
		// ExportDisk accepts general artifact strings. Preserve this known E's
		// literal filename across that boundary by using the identity of the
		// file already opened here, without changing its path or location.
		if parsed, parseErr := manifest.ParseRef(a.ref); parseErr != nil || parsed != r {
			if root, ok := opened.RootManifestKey(); ok {
				r.DigestScheme, r.Digest = "manifest", manifest.HexKey(root)
			} else {
				r.DigestScheme, r.Digest = opened.Digest()
			}
			if err := r.Validate(); err != nil {
				return nil, err
			}
			a.ref = r.String()
		}
		a.dir = filepath.Dir(opened.ResolvedPath())
		// Supply available trusted paths for selected Bundle members. Export
		// may retain external refs without a mapping on this publishing node.
		if bundle := opened.BundleReader(); bundle != nil && (req.Operation == "list" || req.RefLocationParent != "") {
			for _, ref := range bundle.Refs() {
				if err := add(ref); err != nil {
					return nil, err
				}
			}
		}
	}
	a.config, a.checkpoint, err = sandboxfile.ReadDiskTable(ctx, a.root)
	if err != nil {
		return nil, err
	}
	return a, nil
}

// inventory reads only committed metadata and logical sizes. A v4 ordinary
// disk's current diff may be its only layer and its size lives in that version.
func (a *workspaceArchive) inventory(ctx context.Context, plan []workspace.Entry) ([]ctl.DiskState, error) {
	var pins *artifact.PinnedDiffCheckpoints
	defer func() { _ = pins.Close() }()
	states := make([]ctl.DiskState, 0, len(plan))
	for _, disk := range a.config.Boot.Disks {
		if !slices.ContainsFunc(plan, func(e workspace.Entry) bool { return e.Name == disk.Name }) {
			continue
		}
		state := ctl.DiskState{Name: disk.Name, State: "ready"}
		var capacity int64
		switch {
		case disk.Unbound():
			state.State = "unbound"
			var err error
			capacity, err = disk.Slot.Capacity()
			if err != nil {
				return nil, err
			}
		case disk.Binding != nil:
			capacity = disk.Binding.SizeBytes
		case a.checkpoint != nil:
			if pins == nil {
				var err error
				pins, err = a.storage.PinDiffCheckpoints(ctx, a.dir, a.checkpoint)
				if err != nil {
					return nil, err
				}
			}
			view := pins.Disks[disk.Name]
			if view == nil {
				return nil, errors.New("missing saved workspace version")
			}
			capacity = int64(view.Size())
		default:
			if err := AddLocation(a.locations, a.parent, disk.Base); err != nil {
				return nil, err
			}
			r, err := manifest.ParseBaseRef(disk.Base)
			if err != nil {
				return nil, err
			}
			store := a.storage
			if carrier, ok := a.root.(*artifact.OpenedFile); ok && carrier.ScopedFetcher() != nil {
				store = a.storage.BorrowWithFetcher(carrier.ScopedFetcher())
			}
			layer, err := OpenLayer(ctx, store, r, a.dir, a.locations)
			if err != nil {
				return nil, err
			}
			if !disk.PureBlock {
				layer, _, err = sandboxfile.PayloadIfSandbox(ctx, layer, filepath.Ext(r.Path) == ".sandbox")
				if err != nil {
					return nil, err
				}
			}
			capacity = int64(layer.Size())
			if err := layer.Close(); err != nil {
				return nil, err
			}
		}
		if capacity > 0 {
			state.SizeBytes = &capacity
		}
		states = append(states, state)
	}
	return states, nil
}

func (a *workspaceArchive) publish(guard context.Context, request Request, name string) (artifact.DiskExportResult, error) {
	req := artifact.PublishDiskRequest{Mode: request.Mode, Source: artifact.FrozenPublishSource{Reference: a.ref, Directory: a.dir, DiskName: name}, RefLocations: a.locations, Target: artifact.PublicationTarget{Kind: artifact.PublicationStore}}
	parent := request.RefLocationParent
	publication := reflocation.PublicationName(request.Publication)
	if parent != "" {
		output, err := reflocation.Resolve(parent, publication)
		if err != nil {
			return artifact.DiskExportResult{}, err
		}
		req.Target = artifact.PublicationTarget{Kind: artifact.PublicationDirectory, Location: publication, Directory: output.Path}
		// Path derivation does not open layers. Keep these optional mappings
		// for legacy conversion or layer-limit compaction, which actually read
		// selected parents. Retaining portable refs needs no configured parent.
		for _, saved := range a.config.Boot.Disks {
			if saved.Name != name {
				continue
			}
			for _, raw := range append([]string{saved.Base}, saved.BaseFromRefs...) {
				if err := AddLocation(a.locations, parent, raw); err != nil {
					return artifact.DiskExportResult{}, err
				}
			}
			break
		}
	}
	published, err := a.storage.PublishDisk(guard, req)
	if errors.Is(err, artifact.ErrDiskUnbound) || errors.Is(err, artifact.ErrDiskLayout) {
		return artifact.DiskExportResult{}, artifact.ErrDiskUnbound
	}
	if err != nil {
		return artifact.DiskExportResult{}, err
	}
	// ExportDisk validates its actual source and committed output. Retained
	// portable layers are already published and may be unavailable on this node;
	// check their transfer contract without reopening or remapping them here.
	if err := migrationtoken.ValidateWorkspaceDisk(published.Disk); err != nil {
		return artifact.DiskExportResult{}, err
	}
	return published, nil
}
