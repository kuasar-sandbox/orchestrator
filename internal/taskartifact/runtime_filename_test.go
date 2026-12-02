package taskartifact

import (
	"bytes"
	"context"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/chunker"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/orchestrator/internal/configsock"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

func TestPrepareSandboxLiteralRuntimeMarkerFilename(t *testing.T) {
	for _, name := range []string{
		"sandbox@runtime:old.bundle",
		"sandbox@runtime:old:digest:" + strings.Repeat("a", 64),
	} {
		t.Run(name, func(t *testing.T) {
			dir, _, source, _, _ := writeTaskLocalArtifacts(t, "resources:\n  capacity: {cpu: 3, memory: 768MiB}\nboot: {}\n", nil, false)
			path := filepath.Join(dir, name)
			if err := os.Rename(source, path); err != nil {
				t.Fatal(err)
			}
			// A truncated annotation-aware path names a different valid E. The
			// assertion must prove we read the intended file, not just any E.
			_, _, decoy, _, _ := writeTaskLocalArtifacts(t, "resources:\n  capacity: {cpu: 1, memory: 64MiB}\nboot: {}\n", nil, false)
			data, err := os.ReadFile(decoy)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "sandbox"), data, 0600); err != nil {
				t.Fatal(err)
			}
			input := "file://" + path
			spec := configsock.ArtifactPrepareSpec{RootSourceKind: string(types.ResumeSourceSandbox), LaunchMode: string(types.LaunchCold), RootRef: input, RelativeDir: t.TempDir()}
			result, err := Prepare(context.Background(), spec)
			if err != nil || result.Summary.Capacity.CPU != 3 || result.PreparedSource.Ref != input || result.Summary.RootSource.Ref != input {
				t.Fatalf("literal E preparation: %+v, %v", result, err)
			}

			storage, err := artifact.NewProcessStorage(nil)
			if err != nil {
				t.Fatal(err)
			}
			defer storage.Close()
			staged, err := StageDiskTable(context.Background(), input, storage, nil, t.TempDir())
			if err != nil || staged.Resources.Capacity.CPU != 3 || staged.Boot.Runtime != result.SourceSandboxConfig.Boot.Runtime {
				t.Fatalf("materialization read a different E: %+v, %v", staged, err)
			}
			// Exercise the same staging boundary through a real Workspace append.
			spec.SBXCreateWorkspaces = []workspace.Prepared{{Name: "future", Mounts: []workspace.Mount{{Path: "/future"}}}}
			appended, err := Prepare(context.Background(), spec)
			if err != nil || appended.Summary.Capacity.CPU != 3 || len(appended.SourceSandboxConfig.Boot.Disks) != 1 || appended.SourceSandboxConfig.Boot.Disks[0].Name != "future" {
				t.Fatalf("Workspace append lost literal E: %+v, %v", appended, err)
			}
		})
	}
}

func TestPrepareSnapshotLiteralRuntimeMarkerCarriers(t *testing.T) {
	refs := []string{
		"file://dependency@runtime:old.bundle",
		"file://dependency@runtime:old:digest:" + strings.Repeat("a", 64) + ".bundle",
	}
	path, _, cfg := writeTaskManifestBundle(t, t.TempDir(), refs, "boot: {}\n")
	result, err := Prepare(context.Background(), configsock.ArtifactPrepareSpec{
		RootSourceKind: string(types.ResumeSourceSnapshot), LaunchMode: string(types.LaunchMemory),
		RootRef: path, ManifestConfig: cfg,
	})
	if err != nil || result.PreparedSource.Ref != path {
		t.Fatalf("literal physical carrier rejected: %+v, %v", result, err)
	}
}

func TestBindBundleMemberLiteralRuntimeMarkerCarrier(t *testing.T) {
	for _, name := range []string{
		"dependency@runtime:old.bundle",
		"dependency@runtime:old:digest:" + strings.Repeat("a", 64) + ".bundle",
	} {
		t.Run(name, func(t *testing.T) {
			ctx, dir := context.Background(), t.TempDir()
			key := [32]byte{0x41, 0x42, 0x43}
			cfg := &manifest.Config{
				Manifest: manifest.ManifestSubConfig{Key: hex.EncodeToString(key[:])},
				Chunker:  chunker.Config{Mode: "fixed", Fixed: chunker.FixedConfig{Size: "4KiB"}},
				Crypto:   manifestcrypto.Config{Chunk: "aes", Manifest: "aes"},
			}
			sink, err := snapshot.NewBundleSink(ctx, dir, "dependency", cfg, func() ([32]byte, error) { return key, nil }, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer sink.Close()
			want := bytes.Repeat([]byte{0x52}, 4096)
			layerRef, _, err := sink.AbsorbOverlay(ctx, bytes.NewReader(want), nil)
			if err != nil {
				t.Fatal(err)
			}
			path, err := sink.CommitDisk(ctx, []string{layerRef})
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(path, filepath.Join(dir, name)); err != nil {
				t.Fatal(err)
			}
			carrier := "file://" + name
			rootPath, _, rootKey, _ := writeTaskManifestBundleArtifacts(t, dir, []string{carrier}, "boot:\n  disks:\n  - base: "+layerRef+"\n")
			rootRef := "file://" + rootPath + "@manifest:" + rootKey
			parsed, err := manifest.ParseBaseRef(rootRef)
			if err != nil {
				t.Fatal(err)
			}
			storage, err := artifact.NewProcessStorage(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer storage.Close()
			opened, err := storage.OpenFileWithLocations(ctx, rootPath, parsed, nil)
			if err != nil {
				t.Fatal(err)
			}
			root, err := sandboxfile.Open(ctx, opened)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			bound, err := bindBundleMembers(ctx, rootRef, opened, root.Portable)
			if err != nil {
				t.Fatal(err)
			}
			member, err := manifest.ParseBaseRef(bound.Boot.Disks[0].Base)
			if err != nil || member.Path != name || member.DigestScheme != "manifest" || "manifest://"+member.Digest != layerRef {
				t.Fatalf("selected member carrier changed: %#v, %v", member, err)
			}
			stream, err := openArtifactStream(ctx, member.String(), dir, storage, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer stream.Close()
			got := make([]byte, len(want))
			if _, err := stream.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, want) {
				t.Fatalf("selected member content changed: %x, %v", got, err)
			}
		})
	}
}

func TestSnapshotDeclarationRetainedAcrossBaseResolution(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sandbox-runtime.erofs")
	digest := strings.Repeat("a", 64)
	required := writeAdmissionRuntime(t, path, digest)
	spec, _ := runtimeAdmissionArtifacts(t, required)
	spec.Runtime = "file://" + path
	base := spec.Source.Ref
	spec.Source.Ref += "@runtime:sandbox-runtime.erofs:digest:" + digest
	if err := CheckSnapshotRuntime(context.Background(), spec); err != nil {
		t.Fatalf("annotated S admission: %v", err)
	}
	prepare := configsock.ArtifactPrepareSpec{RootSourceKind: string(types.ResumeSourceSnapshot), LaunchMode: string(types.LaunchMemory), RootRef: spec.Source.Ref, RelativeDir: spec.RelativeDir, SnapshotRuntime: spec.Runtime}
	result, err := Prepare(context.Background(), prepare)
	if err != nil || result.PreparedSource.Ref != spec.Source.Ref || result.Summary.RootSource.Ref != spec.Source.Ref {
		t.Fatalf("S declaration was lost: %+v, %v", result, err)
	}
	parsed, err := manifest.ParseRef(result.PreparedSource.Ref)
	if err != nil || parsed.Runtime.Basename != "sandbox-runtime.erofs" || parsed.Runtime.Digest != digest {
		t.Fatalf("S declaration changed: %#v, %v", parsed, err)
	}
	spec.Source.Ref = base + "@runtime:invalid"
	prepare.RootRef = spec.Source.Ref
	if err := CheckSnapshotRuntime(context.Background(), spec); err == nil {
		t.Fatal("runtime admission accepted malformed S declaration")
	}
	if _, err := Prepare(context.Background(), prepare); err == nil {
		t.Fatal("task preparation accepted malformed S declaration")
	}
}
