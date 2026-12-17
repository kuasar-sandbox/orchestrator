package taskartifact

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/orchestrator/internal/configsock"
	"github.com/kuasar-sandbox/orchestrator/internal/workspacedisk"

	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

// prepareWorkspaceSandbox creates an ordinary E in this instance's checkpoint
// directory. The original E remains the admitted template, including on retry.
func prepareWorkspaceSandbox(ctx context.Context, spec configsock.ArtifactPrepareSpec, topology types.ArtifactDiskTopology, storage *artifact.ProcessStorage, locations rtconfig.RefLocations, bundleRefs []string) (_ string, _ *rtconfig.PortableSandboxConfig, retErr error) {
	var captured []workspace.Entry
	if raw := topology.WorkspaceTopology; raw != "" {
		var err error
		captured, err = workspace.Parse(raw)
		if err != nil {
			return "", nil, err
		}
	}
	var names []string
	for _, d := range topology.Disks {
		names = append(names, d.Name)
	}
	added, err := workspace.AdditionalDevices(names, captured, spec.SBXCreateWorkspaces)
	if err != nil || len(added) == 0 {
		return "", nil, err
	}
	if !filepath.IsAbs(spec.RelativeDir) {
		return "", nil, errors.New("workspace SBX requires the instance checkpoint directory")
	}
	// The whole-graph reader needs the optional named source locations when
	// choosing a Bundle member. Carry only selected locations into the child.
	for _, raw := range bundleRefs {
		if err := workspacedisk.AddLocation(locations, spec.RefLocationParent, raw); err != nil {
			return "", nil, err
		}
	}
	root, parent, err := workspaceRoot(ctx, spec.RootRef, storage, locations, spec.RelativeDir)
	if err != nil {
		return "", nil, err
	}
	defer func() { retErr = errors.Join(retErr, root.Close()) }()
	child := root.Portable
	child.Version = 2
	// A caller-supplied mount list replaces ordinary application mounts.
	// The source E owns all disk mounts, including disks absent from metadata.
	if len(spec.SBXCreateMounts) > 0 {
		if err := rtconfig.ValidateMountPaths(spec.SBXCreateMounts); err != nil {
			return "", nil, err
		}
		var diskMounts []rtconfig.MountConfig
		for _, m := range child.Mounts {
			if m.Type == "disk" {
				diskMounts = append(diskMounts, m)
			}
		}
		var kept []rtconfig.MountConfig
		for _, m := range spec.SBXCreateMounts {
			if m.Type == "disk" {
				if !slices.Contains(diskMounts, m) {
					return "", nil, fmt.Errorf("workspace: requested disk mount %s differs from source", m.Target)
				}
				continue
			}
			kept = append(kept, m)
		}
		child.Mounts = append(kept, diskMounts...)
	}
	sink := snapshot.NewFileSink(spec.RelativeDir, "workspace", storage.LocalCodec(), storage.LocalRequired(), nil)
	defer func() { retErr = errors.Join(retErr, sink.Close()) }()
	for _, p := range added {
		d := rtconfig.PortableDiskConfig{Name: p.Name, Slot: p.Slot}
		if p.Disk == nil && d.Slot == nil {
			d.Slot = &rtconfig.DiskSlotConfig{}
		}
		if p.Disk != nil {
			for name, dir := range p.RefLocations {
				if old, ok := locations[name]; ok && old != dir {
					return "", nil, fmt.Errorf("workspace %q: conflicting location %s", p.Name, name)
				}
				locations[name] = dir
			}
			fixed, err := workspacedisk.FreezeSeed(ctx, *p.Disk, storage, locations, spec.RelativeDir)
			if err != nil {
				return "", nil, fmt.Errorf("workspace %q: %w", p.Name, err)
			}
			var refs []string
			for _, raw := range append([]string{fixed.Base}, fixed.BaseFromRefs...) {
				ref, err := manifest.ParseBaseRef(raw)
				if err != nil {
					return "", nil, err
				}
				if ref.Scheme == manifest.RefSchemeFile && ref.Location == "" {
					if filepath.Dir(ref.Path) == spec.RelativeDir && ref.Digest != "" {
						ref.Path = filepath.Base(ref.Path)
						raw = ref.String()
					} else {
						raw, err = copyWorkspaceLayer(ctx, raw, storage, locations, sink)
						if err != nil {
							return "", nil, err
						}
					}
				}
				refs = append(refs, raw)
			}
			d.PureBlock, d.Base, d.BaseFromRefs = true, refs[0], refs[1:]
		}
		child.Boot.Disks = append(child.Boot.Disks, d)
		for _, m := range p.Mounts {
			child.Mounts = append(child.Mounts, rtconfig.MountConfig{Type: "disk", Source: p.Name, Target: m.Path, Subpath: m.Subpath})
		}
		captured = append(captured, workspace.Entry{Name: p.Name, Mounts: p.Mounts})
	}
	if child.Metadata == nil {
		child.Metadata = make(map[string]string)
	}
	child.Metadata[workspace.Namespace] = workspace.TopologyJSON(captured)
	// The checkpoint budget includes both saved and newly appended disks.
	payload, content, err := workspaceLivePayload(root, parent, spec.SBXCreateWorkspaces, spec.SBXCreateOverrideBytes)
	if err != nil {
		return "", nil, err
	}
	source, err := sandboxfile.BuildSourceContext(ctx, payload, root.ImageConfig, content)
	if err != nil {
		return "", nil, err
	}
	ref, _, err := sink.AbsorbSandbox(ctx, source)
	return ref, child, err
}

// A Live E already names immutable layers. Bind them to the exact receiver
// before writing the child E, so its disks outlive the metadata view without
// materializing them on the critical path. StageDiskTable still relocates.
func workspaceRoot(ctx context.Context, raw string, storage *artifact.ProcessStorage, locations rtconfig.RefLocations, directory string) (*sandboxfile.Root, string, error) {
	if !strings.HasPrefix(raw, "live://") {
		root, err := stageSandboxRoot(ctx, raw, storage, locations, directory)
		return root, "", err
	}
	ref, err := manifest.ParseBaseRef(raw)
	if err != nil {
		return nil, "", err
	}
	stream, view, err := storage.OpenLive(ctx, ref)
	if err != nil {
		return nil, "", err
	}
	root, err := sandboxfile.Open(ctx, stream)
	if err != nil {
		return nil, "", err
	}
	root.Portable, err = view.ScopeLiveGraph(root.Portable)
	if err != nil {
		return nil, "", errors.Join(err, root.Close())
	}
	parent, err := view.ScopeLiveRef(raw)
	if err != nil {
		return nil, "", errors.Join(err, root.Close())
	}
	return root, parent, nil
}

// Keep the embedded ext4 data in the authenticated parent. The new self
// layer consists entirely of holes, so reads fall through to the parent
// payload and then its original lower layers. Direct EROFS images require
// their embedded config and a full chain cannot accept another lower.
func workspaceLivePayload(root *sandboxfile.Root, parent string, choices []workspace.Prepared, overrideBytes int) (sparse.Source, []byte, error) {
	original := func() (sparse.Source, []byte, error) {
		content, err := rtconfig.MarshalPortableSandboxConfig(root.Portable)
		return root.Payload, content, err
	}
	disk := &root.Portable.Boot.Root
	var refs *[]string
	switch {
	case parent == "" || root.ImageConfig != nil:
		return original()
	case disk.Base == "self":
		refs = &disk.BaseFromRefs
	case disk.Overlay != nil && disk.Overlay.Base == "self":
		refs = &disk.Overlay.BaseFromRefs
	default:
		return original()
	}
	limit := liveParentConfigLimit(root.Portable, len(*refs), choices)
	if overrideBytes < 0 || overrideBytes >= limit {
		return original()
	}
	// Encode the candidate once on the fast path. Even if the child fits,
	// retaining or exporting it can still exceed the canonical YAML limit.
	lowers := *refs
	*refs = append([]string{parent}, lowers...)
	content, err := rtconfig.MarshalPortableSandboxConfig(root.Portable)
	if err != nil || len(content) > limit-overrideBytes {
		*refs = lowers
		return original()
	}
	size := root.Payload.Size()
	holes, err := sparse.NewSource(bytes.NewReader(nil), size, []sparse.Extent{{Size: size}})
	if err != nil {
		*refs = lowers
		return nil, nil, err
	}
	return holes, content, nil
}

// The parent costs one reference now. Managed startup binds self to the
// derived file, which becomes another lower on the next checkpoint export.
func liveParentConfigLimit(cfg *rtconfig.PortableSandboxConfig, rootLowers int, choices []workspace.Prepared) int {
	const extra = 2
	if rootLowers+extra > rtconfig.MaxPortableLayerRefs {
		return 0
	}
	// Reserve 64 KiB for the derived file binding, up to eight disk tops,
	// slot bindings and YAML structure. User-supplied layers for deferred
	// binds can be much longer and are absent from the child, so count them
	// separately. This only limits the optional sparse representation.
	const checkpointHeadroom = 64 << 10
	limit := rtconfig.MaxPortableConfigBytes - checkpointHeadroom
	refs := len(workspacedisk.PortableArtifactRefs(cfg)) + extra
	exportDelta := 0
	for _, disk := range cfg.Boot.Disks {
		pure, lowers := disk.PureBlock, len(disk.BaseFromRefs)
		if disk.Unbound() {
			// Create binds selected existing slots after startup. An empty
			// disk (including disk:{}) adds no base, but still gets a top.
			i := slices.IndexFunc(choices, func(p workspace.Prepared) bool { return p.Name == disk.Name })
			if i < 0 || (choices[i].Disk == nil && !choices[i].DefaultFromSlot) {
				continue
			}
			if d := choices[i].Disk; d != nil && d.Base != "" {
				pure, lowers = true, len(d.BaseFromRefs)
				refs += 1 + lowers
				limit -= len(d.Base)
				for _, ref := range d.BaseFromRefs {
					limit -= len(ref)
				}
			}
		}
		// Materialization adds a top per bound disk. A full pure block
		// chain collapses to a single top only after all binds succeed.
		if pure && lowers == rtconfig.MaxPortableLayerRefs {
			exportDelta -= lowers
		} else {
			exportDelta++
		}
	}
	if refs > rtconfig.MaxPortableArtifactRefs || refs+exportDelta > rtconfig.MaxPortableArtifactRefs {
		return 0
	}
	return limit
}

func copyWorkspaceLayer(ctx context.Context, raw string, storage *artifact.ProcessStorage, locations rtconfig.RefLocations, sink *snapshot.FileSink) (_ string, retErr error) {
	stream, err := openArtifactStream(ctx, raw, "", storage, locations)
	if err != nil {
		return "", err
	}
	defer func() { retErr = errors.Join(retErr, stream.Close()) }()
	ref, _, err := sink.AbsorbOverlaySource(ctx, stream)
	return ref, err
}

// StageDiskTable relocates an ordinary or checkpoint E into directory and
// returns its complete saved device graph. Unlocated references in the result
// resolve relative to directory. The returned graph owns no open resources.
func StageDiskTable(ctx context.Context, raw string, storage *artifact.ProcessStorage, locations rtconfig.RefLocations, directory string) (*rtconfig.PortableSandboxConfig, error) {
	root, err := stageSandboxRoot(ctx, raw, storage, locations, directory)
	if err != nil {
		return nil, err
	}
	return root.Portable, root.Close()
}

func stageSandboxRoot(ctx context.Context, raw string, storage *artifact.ProcessStorage, locations rtconfig.RefLocations, directory string) (*sandboxfile.Root, error) {
	input, err := parseArtifactRef(raw, directory)
	if err != nil {
		return nil, err
	}
	if input.Scheme == manifest.RefSchemeFile && input.Location == "" && !filepath.IsAbs(input.Path) {
		input.Path = filepath.Join(directory, input.Path)
	}
	materializationRef, err := sandboxMaterializationRef(ctx, input, storage, locations, directory)
	if err != nil {
		return nil, err
	}
	// The whole-artifact publisher relocates every disk layout and pins the
	// version of each writable disk referenced by a checkpoint.
	staged, err := storage.MaterializeCheckpoint(ctx, materializationRef, locations, directory)
	if err != nil {
		return nil, fmt.Errorf("stage source Sandbox E: %w", err)
	}
	stream, err := openArtifactStream(ctx, staged.Ref, directory, storage, locations)
	if err != nil {
		return nil, err
	}
	root, err := sandboxfile.Open(ctx, stream)
	if err != nil {
		return nil, err
	}
	if file, ok := stream.(*artifact.OpenedFile); ok && file.ManifestFetcher() != nil {
		root.Portable, err = bindBundleMembers(ctx, staged.Ref, file, root.Portable)
		if err != nil {
			return nil, errors.Join(err, root.Close())
		}
	}
	return root, nil
}

// MaterializeCheckpoint also accepts snapshots, so its string parser cannot
// infer that annotation-looking text in this known E filename is literal.
// Bind the actual file's existing content identity before crossing that API;
// keep the original path and location, and never infer a digest from its name.
func sandboxMaterializationRef(ctx context.Context, input manifest.Ref, storage *artifact.ProcessStorage, locations rtconfig.RefLocations, directory string) (string, error) {
	if parsed, err := manifest.ParseRef(input.String()); err == nil && parsed == input {
		return input.String(), nil
	}
	path, err := locations.ResolveFile(input, directory)
	if err != nil {
		return "", err
	}
	opened, err := storage.OpenFileWithLocations(ctx, path, input, locations)
	if err != nil {
		return "", err
	}
	if key, ok := opened.RootManifestKey(); ok {
		input.DigestScheme, input.Digest = "manifest", manifest.HexKey(key)
	} else {
		input.DigestScheme, input.Digest = opened.Digest()
	}
	if err := errors.Join(input.Validate(), opened.Close()); err != nil {
		return "", err
	}
	return input.String(), nil
}

// A copied Bundle keeps its manifest references implicit. Once the child E
// is in a tarstream, each borrowed member needs its selected Bundle carrier.
func bindBundleMembers(ctx context.Context, rootRef string, file *artifact.OpenedFile, cfg *rtconfig.PortableSandboxConfig) (*rtconfig.PortableSandboxConfig, error) {
	carrier, err := manifest.ParseBaseRef(rootRef)
	if err != nil {
		return nil, err
	}
	rewrite := map[string]string{}
	for _, raw := range workspacedisk.PortableArtifactRefs(cfg) {
		ref, err := manifest.ParseBaseRef(raw)
		if err != nil {
			return nil, err
		}
		if ref.Scheme != manifest.RefSchemeManifest {
			continue
		}
		key, err := manifest.ParseKeyRef(ref.Path)
		if err != nil {
			return nil, err
		}
		member, err := file.ManifestFetcher().SelectManifest(ctx, key)
		if err != nil {
			return nil, err
		}
		if member.Reader == nil {
			continue
		}
		at := carrier
		if member.Ref != "" {
			at, err = manifest.ParseBaseRef(member.Ref)
			if err != nil {
				return nil, err
			}
		}
		if at.Scheme == manifest.RefSchemeFile && at.Location == "" && filepath.Base(at.Path) == at.Path {
			at.Location = carrier.Location
		}
		at.DigestScheme, at.Digest = "manifest", ref.Path
		rewrite[raw] = at.String()
	}
	return cfg.RewriteDiskArtifactRefs(rewrite)
}
