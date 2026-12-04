package builder

import (
	"bytes"
	"os"
	"reflect"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/sandboxcfg"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	"github.com/kuasar-sandbox/orchestrator/internal/workspacedisk"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

func TestWorkspaceBuildPublishesAddedEmptySlots(t *testing.T) {
	for _, bundle := range []bool{false, true} {
		for _, inherited := range []bool{false, true} {
			for _, override := range []bool{false, true} {
				name := "store"
				if bundle {
					name = "bundle"
				}
				if inherited {
					name += "/inherited"
				} else {
					name += "/image-only"
				}
				if override {
					name += "/mount-override"
				}
				t.Run(name, func(t *testing.T) {
					f := newPublicationFixture(t)
					parent := f.pipeline(t, "parent", f.localImageRef, nil, bundle)
					parent.target = types.BuildTarget{Kind: types.BuildTargetSandbox}
					if inherited {
						installInheritedWorkspaceFixture(t, parent, bytes.Repeat([]byte{'A'}, 8192))
					}
					if err := parent.prepareWorkspaces(); err != nil {
						t.Fatal(err)
					}
					source, err := parent.publishSandboxTarget()
					if err != nil {
						t.Fatal(err)
					}
					child := f.pipeline(t, "with-new-slots", f.localImageRef, parent.spec.RefLocations, bundle)
					child.target = parent.target
					child.spec.Paths.OverlayDiffTpl = "mkfs://ext4?size=16MiB"
					if override {
						child.spec.SandboxNamespaces = []string{sandboxcfg.NsMounts}
						child.spec.SandboxSpec.Mounts = []rtconfig.MountConfig{{Type: "tmpfs", Target: "/scratch"}}
					}
					read := func(raw string) *rtconfig.PortableSandboxConfig {
						t.Helper()
						ref, err := manifest.ParseRef(raw)
						if err != nil {
							t.Fatal(err)
						}
						src, err := workspacedisk.OpenLayer(child.ctx, child.artifacts.storage, ref, "", child.artifacts.locations)
						if err != nil {
							t.Fatal(err)
						}
						cfg, _, err := sandboxfile.ReadDiskTable(child.ctx, src)
						closeErr := src.Close()
						if err != nil || closeErr != nil {
							t.Fatalf("read source: %v %v", err, closeErr)
						}
						return cfg
					}
					child.spec.SourceSandboxRef = source
					child.spec.SourceSandboxConfig = read(source)
					before, err := rtconfig.MarshalPortableSandboxConfig(child.spec.SourceSandboxConfig)
					if err != nil {
						t.Fatal(err)
					}
					child.spec.SandboxSpec.WorkspacePlan = []workspace.Prepared{
						{Name: "auto", Slot: &rtconfig.DiskSlotConfig{}, Mounts: []workspace.Mount{{Path: "/auto"}}},
						{Name: "fixed", Slot: &rtconfig.DiskSlotConfig{Size: new("1GiB")}, Mounts: []workspace.Mount{{Path: "/fixed"}}},
					}
					if err := child.prepareWorkspaces(); err != nil {
						t.Fatal(err)
					}
					stageB := mustSourceStepsYAML(t, child)
					wantMounts := []rtconfig.MountConfig{}
					for _, m := range child.spec.SourceSandboxConfig.Mounts {
						if m.Type == "disk" {
							wantMounts = append(wantMounts, m)
						}
					}
					wantMounts = append(wantMounts, rtconfig.MountConfig{Type: "tmpfs", Target: "/auto"}, rtconfig.MountConfig{Type: "tmpfs", Target: "/fixed"})
					if !reflect.DeepEqual(stageB["mounts"], wantMounts) {
						t.Fatalf("B mounts = %+v, want %+v", stageB["mounts"], wantMounts)
					}
					verify := func(cfg *rtconfig.PortableSandboxConfig) {
						t.Helper()
						if override {
							found := false
							for _, mount := range cfg.Mounts {
								if mount.Type == "tmpfs" && mount.Target == "/scratch" {
									found = true
								}
							}
							if !found {
								t.Fatal("explicit ordinary mount override disappeared")
							}
						}
						wantNames := []string{"auto", "fixed"}
						if inherited {
							wantNames = append([]string{"reserved", "data"}, wantNames...)
						}
						var gotNames []string
						for _, disk := range cfg.Boot.Disks {
							gotNames = append(gotNames, disk.Name)
						}
						if !reflect.DeepEqual(gotNames, wantNames) {
							t.Fatalf("published disks = %v; want %v", gotNames, wantNames)
						}
						if len(workspace.Captured(cfg)) != len(wantNames) {
							t.Fatalf("workspace topology disagrees with published disks: %+v", cfg)
						}
						for i, name := range []string{"auto", "fixed"} {
							disk := cfg.Boot.Disks[len(cfg.Boot.Disks)-2+i]
							if !disk.Unbound() || (name == "auto" && disk.Slot.Size != nil) || (name == "fixed" && (disk.Slot.Size == nil || *disk.Slot.Size != "1GiB")) {
								t.Fatalf("new slot changed: %+v", disk)
							}
							found := false
							for _, mount := range cfg.Mounts {
								if mount.Type == "disk" && mount.Source == name && mount.Target == "/"+name {
									found = true
								}
							}
							if !found {
								t.Fatalf("missing mount for %s: %+v", name, cfg.Mounts)
							}
						}
						if inherited && (cfg.Boot.Disks[1].Binding == nil || cfg.Boot.Disks[1].Binding.ID != "original-binding") {
							t.Fatal("inherited binding changed")
						}
					}
					output, err := child.publishSandboxTarget()
					if err != nil {
						t.Fatal(err)
					}
					verify(read(output))
					if err := child.publishPhaseCImage(); err != nil {
						t.Fatal(err)
					}
					_, boot, _, err := child.templateBoot()
					if err != nil {
						t.Fatal(err)
					}
					verify(read(boot))
					// Publication and C0 assembly never mutate the frozen source object.
					afterSource := read(source)
					after, err := rtconfig.MarshalPortableSandboxConfig(afterSource)
					if err != nil || !bytes.Equal(before, after) {
						t.Fatalf("source graph changed: %v", err)
					}
				})
			}
		}
	}
}

func TestBuildDoesNotStageSourceWithOnlyEmptySlots(t *testing.T) {
	f := newPublicationFixture(t)
	p := f.pipeline(t, "empty-slot", f.localImageRef, nil, false)
	p.target = types.BuildTarget{Kind: types.BuildTargetSandbox}
	slot := workspace.Prepared{Name: "empty", Slot: &rtconfig.DiskSlotConfig{}, Mounts: []workspace.Mount{{Path: "/empty"}}}
	cfg := &rtconfig.PortableSandboxConfig{
		Version:  2,
		Mounts:   []rtconfig.MountConfig{{Type: "disk", Source: "empty", Target: "/empty"}},
		Metadata: workspace.SetTopology(nil, []workspace.Prepared{slot}),
	}
	cfg.Boot.Disks = []rtconfig.PortableDiskConfig{{Name: slot.Name, Slot: slot.Slot}}
	p.spec.SourceSandboxConfig = cfg
	if err := p.prepareWorkspaces(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(p.spec.SandboxSpec.WorkspacePlan, []workspace.Prepared{slot}) || p.spec.SourceSandboxConfig != cfg {
		t.Fatal("inheritance changed the empty slot or reopened its source")
	}
	if _, err := os.Stat(p.phaseRunDir("workspace")); !os.IsNotExist(err) {
		t.Fatalf("unexpected disk staging directory: %v", err)
	}
}
