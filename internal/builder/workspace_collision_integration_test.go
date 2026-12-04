package builder

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	"github.com/kuasar-sandbox/orchestrator/internal/workspacedisk"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

func TestWorkspaceBuildRejectsOrdinaryDiskCollision(t *testing.T) {
	for _, bundle := range []bool{false, true} {
		carrier := "store"
		if bundle {
			carrier = "bundle"
		}
		t.Run(carrier, func(t *testing.T) {
			f := newPublicationFixture(t)
			parent := f.pipeline(t, "mixed-parent", f.localImageRef, nil, bundle)
			parent.target = types.BuildTarget{Kind: types.BuildTargetSandbox}
			installInheritedWorkspaceFixture(t, parent, bytes.Repeat([]byte{'D'}, 8192))
			cfg := parent.spec.SourceSandboxConfig
			cfg.Boot.Disks[1].Slot = nil
			cfg.Boot.Disks[1].Binding = nil
			cfg.Boot.Disks[1].PureBlock = false
			reserved := workspace.Prepared{
				Name: "reserved", Slot: &rtconfig.DiskSlotConfig{},
				Mounts: []workspace.Mount{{Path: "/project"}},
			}
			cfg.Metadata = workspace.SetTopology(cfg.Metadata, []workspace.Prepared{reserved})
			raw, err := rtconfig.MarshalPortableSandboxConfig(cfg)
			if err != nil {
				t.Fatal(err)
			}
			image, err := parent.openCurrentImage()
			if err != nil {
				t.Fatal(err)
			}
			defer image.Close()
			sink := snapshot.NewFileSink(filepath.Dir(parent.spec.SourceSandboxRef), "mixed", nil, false, nil)
			defer sink.Close()
			payload, err := sandboxfile.BuildSourceContext(parent.ctx, image.Payload, image.ImageConfig, raw)
			if err != nil {
				t.Fatal(err)
			}
			ref, path, err := sink.AbsorbSandbox(parent.ctx, payload)
			if err != nil {
				t.Fatal(err)
			}
			if err := sink.CommitSandbox(parent.ctx, ref, path); err != nil {
				t.Fatal(err)
			}
			parent.spec.SourceSandboxRef = path
			if err := parent.prepareWorkspaces(); err != nil {
				t.Fatal(err)
			}
			source, err := parent.publishSandboxTarget()
			if err != nil {
				t.Fatal(err)
			}
			for _, entrypoint := range []string{"prepare", "projection"} {
				t.Run(entrypoint, func(t *testing.T) {
					child := f.pipeline(t, "collision-"+entrypoint, f.localImageRef, parent.spec.RefLocations, bundle)
					child.target = parent.target
					selected, err := manifest.ParseRef(source)
					if err != nil {
						t.Fatal(err)
					}
					reader, err := workspacedisk.OpenLayer(child.ctx, child.artifacts.storage, selected, "", child.artifacts.locations)
					if err != nil {
						t.Fatal(err)
					}
					child.spec.SourceSandboxConfig, _, err = sandboxfile.ReadDiskTable(child.ctx, reader)
					closeErr := reader.Close()
					if err != nil || closeErr != nil {
						t.Fatalf("read mixed source: %v %v", err, closeErr)
					}
					child.spec.SourceSandboxRef = source
					collision := workspace.Prepared{
						Name: "data", Slot: &rtconfig.DiskSlotConfig{},
						Mounts: []workspace.Mount{{Path: "/replacement"}},
					}
					child.spec.SandboxSpec.WorkspacePlan = []workspace.Prepared{collision}
					if entrypoint == "prepare" {
						err = child.prepareWorkspaces()
					} else {
						child.spec.SandboxSpec.WorkspacePlan = []workspace.Prepared{reserved, collision}
						_, err = child.buildColdConfig()
					}
					if err == nil || !strings.Contains(err.Error(), "collides with source disk") {
						t.Fatalf("ordinary source disk collision was not rejected: %v", err)
					}
				})
			}
		})
	}
}
