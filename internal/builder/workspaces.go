package builder

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/sandboxcfg"
	"github.com/kuasar-sandbox/orchestrator/internal/taskartifact"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"gopkg.in/yaml.v3"
)

func (p *buildPipeline) prepareWorkspaces() error {
	s := p.spec
	if err := workspace.ValidateBuildPlan(s.SandboxSpec.WorkspacePlan); err != nil {
		return err
	}
	if p.target.Kind != types.BuildTargetSandbox {
		return nil
	}
	plan := slices.Clone(s.SandboxSpec.WorkspacePlan)
	if source := s.SourceSandboxConfig; source != nil {
		entries := workspace.Captured(source)
		inputs := make(map[string]workspace.Prepared, len(plan))
		for _, entry := range plan {
			inputs[entry.Name] = entry
		}
		inherited := make([]workspace.Prepared, 0, len(entries))
		for _, entry := range entries {
			choice := inputs[entry.Name]
			delete(inputs, entry.Name)
			if choice.Mounts != nil && !slices.Equal(choice.Mounts, entry.Mounts) {
				return fmt.Errorf("workspace %q: source mounts differ", entry.Name)
			}
			for _, disk := range source.Boot.Disks {
				if disk.Name != entry.Name {
					continue
				}
				if choice.Slot != nil {
					if disk.Slot == nil {
						return fmt.Errorf("workspace %q: source has no slot", entry.Name)
					}
					want, e1 := disk.Slot.Capacity()
					got, e2 := choice.Slot.Capacity()
					if e1 != nil || e2 != nil || want != got {
						return fmt.Errorf("workspace %q: source slot capacity differs", entry.Name)
					}
				}
				inherited = append(inherited, workspace.Prepared{Name: entry.Name, Mounts: entry.Mounts, Slot: disk.Slot})
			}
		}
		for _, entry := range plan {
			if _, ok := inputs[entry.Name]; !ok {
				continue
			}
			for _, disk := range source.Boot.Disks {
				if disk.Name == entry.Name {
					return fmt.Errorf("workspace %q: new declaration collides with source disk", entry.Name)
				}
			}
			if entry.Slot == nil {
				return fmt.Errorf("workspace %q: new declaration requires an empty slot", entry.Name)
			}
			inherited = append(inherited, entry)
		}
		plan = inherited
		// Empty slots have no layer or binding to relocate. Ordinary data
		// disks sharing the source with a Workspace still need their graph.
		if len(entries) > 0 && slices.ContainsFunc(source.Boot.Disks, func(d rtconfig.PortableDiskConfig) bool { return !d.Unbound() }) {
			staged, err := p.stageDiskTable(s.SourceSandboxRef)
			if err != nil {
				return err
			}
			s.SourceSandboxConfig = staged
		}
	}
	s.SandboxSpec.WorkspacePlan = plan
	return nil
}

func (p *buildPipeline) stageDiskTable(input string) (*rtconfig.PortableSandboxConfig, error) {
	dir := p.phaseRunDir("workspace")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	return taskartifact.StageDiskTable(p.ctx, input, p.artifacts.storage, p.artifacts.locations, dir)
}

// A memory build with data disks boots the assembled local E. The ordinary
// run --from path restores binding records and allocates fresh private writers.
func (p *buildPipeline) templateBoot() (*sandboxcfg.LaunchProjection, string, bool, error) {
	if len(p.spec.SandboxSpec.WorkspacePlan) == 0 {
		doc, err := p.buildColdLaunchProjection()
		return doc, p.spec.SourceSandboxRef, p.spec.SourceSandboxRef != "", err
	}
	image, err := p.openCurrentImage()
	if err != nil {
		return nil, "", false, err
	}
	defer image.Close()
	cfg, portable, err := p.sandboxAssembly(image)
	if err != nil {
		return nil, "", false, err
	}
	source, err := p.assembleWorkspaceBoot(cfg, portable)
	if err != nil {
		return nil, "", false, err
	}
	document, err := sandboxcfg.MarshalBuildColdConfig(cfg)
	if err != nil {
		return nil, "", false, err
	}
	var host map[string]any
	if err = yaml.Unmarshal(document, &host); err != nil {
		return nil, "", false, err
	}
	host["boot"] = map[string]any{"kernel": cfg.Boot.Kernel, "runtime": cfg.Boot.Runtime, "cmdline": cfg.Boot.Cmdline}
	doc, err := yaml.Marshal(host)
	if err != nil {
		return nil, "", false, err
	}
	projection, err := sandboxcfg.MarshalLaunchProjection(doc, cfg.Launch)
	return projection, source, false, err
}

func (p *buildPipeline) assembleWorkspaceBoot(cfg *rtconfig.SandboxConfig, portable *rtconfig.PortableSandboxConfig) (string, error) {
	dir := p.phaseRunDir("workspace")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	sink := snapshot.NewFileSink(dir, "template", p.artifacts.storage.LocalCodec(), p.artifacts.storage.LocalRequired(), nil)
	return p.writeWorkspaceBoot(cfg, portable, sink, dir)
}

// Staging keeps local dependencies next to the selected E. Resolve those paths
// for the host config; the portable config will again use the content identities.
func (p *buildPipeline) resolveStagedDiskPaths(cfg *rtconfig.SandboxConfig) error {
	if p.spec.SourceSandboxConfig == nil {
		return nil
	}
	for i := range cfg.Boot.Disks {
		root := &cfg.Boot.Disks[i].RootConfig
		refs := []*string{&root.Base}
		for j := range root.BaseFromRefs {
			refs = append(refs, &root.BaseFromRefs[j])
		}
		if root.Overlay != nil {
			refs = append(refs, &root.Overlay.Base)
			for j := range root.Overlay.BaseFromRefs {
				refs = append(refs, &root.Overlay.BaseFromRefs[j])
			}
		}
		for _, field := range refs {
			if *field == "" {
				continue
			}
			ref, err := manifest.ParseRef(*field)
			if err != nil {
				return err
			}
			if ref.Scheme == manifest.RefSchemeFile && ref.Location == "" && !filepath.IsAbs(ref.Path) {
				ref.Path = filepath.Join(p.phaseRunDir("workspace"), ref.Path)
				*field = ref.String()
			}
		}
	}
	return nil
}
