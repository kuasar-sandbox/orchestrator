package workspacedisk

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/reflocation"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

func TestWorkspaceTemplateLiteralRuntimeMarker(t *testing.T) {
	for _, name := range []string{"seed@runtime:old.template", "seed@runtime:old:digest:" + strings.Repeat("a", 64)} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			path := filepath.Join(dir, name)
			want := bytes.Repeat([]byte{0x31}, 4096)
			requireWorkspaceIO(t, os.WriteFile(path, want, 0600))
			requireWorkspaceIO(t, os.WriteFile(filepath.Join(dir, "seed"), bytes.Repeat([]byte{0x42}, 4096), 0600))
			input := "file://" + path
			disk, locations, check, err := Plan([]byte(`{}`), Options{DefaultTemplate: input})
			if err != nil || check || disk.DiffTemplate != input {
				t.Fatalf("literal configured template: %+v, %t, %v", disk, check, err)
			}
			storage, err := artifact.NewProcessStorage(nil)
			requireWorkspaceIO(t, err)
			defer storage.Close()
			output := t.TempDir()
			frozen, err := FreezeSeed(ctx, disk, storage, locations, output)
			requireWorkspaceIO(t, err)
			ref, err := manifest.ParseBaseRef(frozen.Base)
			requireWorkspaceIO(t, err)
			layer, err := OpenLayer(ctx, storage, ref, output, locations)
			requireWorkspaceIO(t, err)
			defer layer.Close()
			got := make([]byte, len(want))
			_, err = layer.ReadAt(ctx, got, 0)
			requireWorkspaceIO(t, err)
			if !bytes.Equal(got, want) {
				t.Fatal("template open used the truncated filename")
			}
		})
	}
}

func TestWorkspaceExportLiteralRuntimeMarkerSandbox(t *testing.T) {
	for _, name := range []string{"sandbox@runtime:old.bundle", "sandbox@runtime:old:digest:" + strings.Repeat("a", 64)} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			source := t.TempDir()
			config, key := workspacePublicationConfig(t)
			sink := snapshot.NewFileSink(source, "source", nil, false, nil)
			defer sink.Close()
			want := bytes.Repeat([]byte{0x31}, 4096)
			base, _, err := sink.AbsorbOverlay(ctx, bytes.NewReader(want), nil)
			requireWorkspaceIO(t, err)
			req := savedWorkspaceRequest(t, source, rtconfig.PortableDiskConfig{Name: "work", PureBlock: true, PortableRootConfig: rtconfig.PortableRootConfig{Base: base}})
			ref, err := manifest.ParseBaseRef(req.Source)
			requireWorkspaceIO(t, err)
			path := filepath.Join(source, name)
			requireWorkspaceIO(t, os.Rename(filepath.Join(source, ref.Path), path))

			wrongBase, _, err := sink.AbsorbOverlay(ctx, bytes.NewReader(bytes.Repeat([]byte{0x42}, len(want))), nil)
			requireWorkspaceIO(t, err)
			decoy := savedWorkspaceRequest(t, source, rtconfig.PortableDiskConfig{Name: "work", PureBlock: true, PortableRootConfig: rtconfig.PortableRootConfig{Base: wrongBase}})
			wrongRef, err := manifest.ParseBaseRef(decoy.Source)
			requireWorkspaceIO(t, err)
			wrong, err := os.ReadFile(filepath.Join(source, wrongRef.Path))
			requireWorkspaceIO(t, err)
			requireWorkspaceIO(t, os.WriteFile(filepath.Join(source, "sandbox"), wrong, 0600))

			req.Source, req.ManifestConfig, req.RefLocationParent = "file://"+path, config, "file://"+t.TempDir()
			result, err := execute(ctx, req, key)
			requireWorkspaceIO(t, err)
			if result.Disk == nil {
				t.Fatal("export returned no disk")
			}
			published, err := manifest.ParseBaseRef(result.Disk.Base)
			requireWorkspaceIO(t, err)
			location, err := reflocation.Resolve(req.RefLocationParent, published.Location)
			requireWorkspaceIO(t, err)
			storage, err := Storage(config, key)
			requireWorkspaceIO(t, err)
			defer storage.Close()
			layer, err := OpenLayer(ctx, storage, published, "", rtconfig.RefLocations{published.Location: location.Path})
			requireWorkspaceIO(t, err)
			defer layer.Close()
			got := make([]byte, len(want))
			_, err = layer.ReadAt(ctx, got, 0)
			requireWorkspaceIO(t, err)
			if !bytes.Equal(got, want) {
				t.Fatal("Workspace export used the truncated E filename")
			}
		})
	}
}
