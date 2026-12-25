package builder

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/orchestrator/internal/reflocation"
	"github.com/kuasar-sandbox/orchestrator/internal/workspacedisk"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandbox"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

// publishWorkspaceTarget emits every local disk dependency and the final E
// through the same sink. Located and remote parents keep the source selected by
// the native dependency plan; staging paths never enter the published graph.
func (p *buildPipeline) publishWorkspaceTarget(image *sandboxfile.FlattenedImage, cfg *rtconfig.SandboxConfig, portable *rtconfig.PortableSandboxConfig) (_ string, retErr error) {
	a := p.artifacts
	if a.stores != nil {
		return p.publishStoreGraph(artifact.RoleSandbox, func(pub *artifact.Publisher) (artifact.PublishResult, error) {
			return p.publishSelectedWorkspace(pub, cfg, portable)
		})
	}
	var destination *artifact.Publisher
	var err error
	switch p.publication.ImageClassTarget {
	case ImageClassManifestStore:
		destination, err = artifact.NewManifestPublisher(a.storage, a.cfg, a.locations, p.progress)
	case ImageClassCheckpointBundleLocation:
		name := reflocation.PublicationName(p.spec.BuildID)
		location, e := reflocation.Resolve(p.spec.CheckpointRefLocationParent, name)
		if e != nil {
			return "", e
		}
		if e = p.addPublicationLocation(name, location); e != nil {
			return "", e
		}
		destination, err = artifact.NewBundleGraphPublisher(a.storage, a.cfg, a.keyFn, a.admission, name, location.Path, a.locations, p.progress)
	default:
		return "", fmt.Errorf("unsupported image-class target %q", p.publication.ImageClassTarget)
	}
	if err != nil {
		return "", err
	}
	defer func() { retErr = errors.Join(retErr, destination.Close()) }()
	source, err := sandbox.AssembleSandboxE(p.ctx, image, portable)
	if err != nil {
		return "", err
	}
	bindings, err := rtconfig.PortableDiskSourcePaths(cfg, portable)
	if err != nil {
		return "", err
	}
	published, err := destination.PublishSandboxGraph(p.ctx, source, p.phaseRunDir("workspace"), bindings)
	if err != nil {
		return "", err
	}
	return validateImageClassPublicationResult(published, artifact.RoleSandbox)
}

// The memory target boots a private E with the initial ext4 upper as its self
// payload. Native captures retain the already-published Phase C IMG as the
// immutable EROFS lower, independently of the checkpoint publication target.
func (p *buildPipeline) writeWorkspaceBoot(cfg *rtconfig.SandboxConfig, portable *rtconfig.PortableSandboxConfig, sink *snapshot.FileSink, directory string) (_ string, retErr error) {
	portable, err := rtconfig.ProjectPortableCold(cfg, rtconfig.PortableProjection{KernelRef: portable.Boot.Kernel, RuntimeRef: portable.Boot.Runtime})
	if err != nil {
		return "", err
	}
	plan, err := p.workspaceDependencyPlan(cfg, portable, directory, false)
	if err != nil {
		return "", err
	}
	defer func() { retErr = errors.Join(retErr, plan.Close()) }()
	rewritten, err := p.emitWorkspaceDependencies(portable, plan, sink)
	if err != nil {
		return "", err
	}
	runtime, err := rtconfig.MarshalPortableSandboxConfig(rewritten)
	if err != nil {
		return "", err
	}
	a := p.artifacts
	staged, err := os.MkdirTemp(directory, ".root-upper-*")
	if err != nil {
		return "", err
	}
	defer func() { retErr = errors.Join(retErr, os.RemoveAll(staged)) }()
	seed, err := workspacedisk.FreezeSeed(p.ctx, rtconfig.DiskV1{Kind: "disk", Version: 1, DiffTemplate: cfg.Boot.Root.Overlay.DiffTemplate}, a.storage, a.locations, staged)
	if err != nil {
		return "", err
	}
	layer, err := manifest.ParseRef(seed.Base)
	if err != nil {
		return "", err
	}
	upper, err := workspacedisk.OpenLayer(p.ctx, a.storage, layer, staged, a.locations)
	if err != nil {
		return "", err
	}
	defer func() { retErr = errors.Join(retErr, upper.Close()) }()
	source, err := sandboxfile.BuildSourceContext(p.ctx, upper, nil, runtime)
	if err != nil {
		return "", err
	}
	ref, path, err := p.commitWorkspaceSandbox(source, sink)
	if err != nil {
		return "", err
	}
	return absoluteCommittedSandbox(sink, ref, path)
}

func (p *buildPipeline) workspaceDependencyPlan(cfg *rtconfig.SandboxConfig, portable *rtconfig.PortableSandboxConfig, directory string, bundleTarget bool) (*sandbox.SandboxDependencyPlan, error) {
	a := p.artifacts
	opts := sandbox.RunOptions{
		Cfg: cfg, PortableConfig: portable, SandboxID: p.spec.BuildID,
		Fetcher: a.storage.Fetcher(), ManifestCfg: a.cfg, CustomerKeyFn: a.keyFn,
		LocalCodec: a.storage.LocalCodec(), LocalRequired: a.storage.LocalRequired(), RefLocations: a.locations,
	}
	return sandbox.PrepareSandboxDependencyPlan(p.ctx, opts, make([]bool, len(portable.Boot.Disks)+1), directory, a.admission, bundleTarget)
}

func (p *buildPipeline) emitWorkspaceDependencies(portable *rtconfig.PortableSandboxConfig, plan *sandbox.SandboxDependencyPlan, sink snapshot.ArtifactSink) (*rtconfig.PortableSandboxConfig, error) {
	replacements, err := plan.Emit(p.ctx, sink, p.progress)
	if err != nil {
		return nil, err
	}
	return portable.RewriteDiskArtifactRefs(replacements)
}

func (p *buildPipeline) commitWorkspaceSandbox(source sparse.Source, sink snapshot.ArtifactSink) (string, string, error) {
	ref, path, err := sink.AbsorbSandbox(p.ctx, source)
	if err != nil {
		return "", "", err
	}
	if err = sink.CommitSandbox(p.ctx, ref, path); err != nil {
		return "", "", err
	}
	return ref, path, nil
}

func absoluteCommittedSandbox(sink snapshot.ArtifactSink, ref, path string) (string, error) {
	selected, carrier, err := snapshot.CommittedArtifactRef(sink, ref, path)
	if err != nil {
		return "", err
	}
	local, err := manifest.ParseRef(selected)
	if err != nil {
		return "", err
	}
	local.Path, err = filepath.Abs(carrier)
	if err != nil {
		return "", err
	}
	return local.String(), nil
}
