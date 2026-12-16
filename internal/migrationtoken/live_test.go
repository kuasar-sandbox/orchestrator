package migrationtoken

import (
	"context"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
)

func TestLiveTokenViews(t *testing.T) {
	p := validPayload()
	p.Version = 2
	s, e := manifest.NewLiveObjectRef([32]byte{1}), manifest.NewLiveObjectRef([32]byte{2})
	s.Runtime = manifest.RuntimeIdentity{Basename: "r", Digest: p.RuntimeDigest}
	p.ResumeSourceRef, p.ResumeSandboxRef = s.String(), e.String()
	r := livesource.Route{ExportID: uuid.NewString(), Address: "a:1234"}
	p.LiveSource = &livesource.Source{Route: r, Refs: []string{s.Service().String(), e.String()}}
	slices.Sort(p.LiveSource.Refs)
	p.LiveSource.SandboxIndexes = []int{slices.Index(p.LiveSource.Refs, e.String())}
	token, err := Seal(testMaterial, p)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Open(testMaterial, token)
	if err != nil || got.LiveSource == nil || !slices.Equal(got.LiveSource.SandboxRefs(), []string{e.String()}) {
		t.Fatal(err)
	}
	p.LiveSource.SandboxIndexes = []int{0, 1}
	if _, err = Seal(testMaterial, p); err == nil {
		t.Fatal("memory in E view")
	}
	size := int64(4096)
	w := LiveWorkspace{Kind: "live-workspace", Version: 1, Disk: rtconfig.DiskV1{Kind: "disk", Version: 1, Size: &size, Base: e.String()}, Source: livesource.Source{Route: r, DiskName: "a"}}
	ctx := context.Background()
	tkn, err := SealLiveWorkspace(ctx, testMaterial, w)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = OpenWorkspace(testMaterial, tkn); err == nil {
		t.Fatal("Live entered ordinary path")
	}
	disk, source, err := OpenAnyWorkspace(ctx, testMaterial, tkn)
	if err != nil || source == nil || source.DiskName != "a" || disk.Base != e.String() || len(source.Refs) != 1 {
		t.Fatal(err)
	}
}

func TestLiveWorkspaceProjection(t *testing.T) {
	p := validPayload()
	p.Version = 2
	s, e, d := manifest.NewLiveObjectRef([32]byte{1}), manifest.NewLiveObjectRef([32]byte{2}), manifest.NewLiveObjectRef([32]byte{3})
	s.Runtime = manifest.RuntimeIdentity{Basename: "r", Digest: p.RuntimeDigest}
	p.ResumeSourceRef, p.ResumeSandboxRef = s.String(), e.String()
	src := &livesource.Source{Route: livesource.Route{ExportID: uuid.NewString(), Address: "a:1234"}, Refs: []string{s.Service().String(), e.String(), d.String()}}
	slices.Sort(src.Refs)
	for i, ref := range src.Refs {
		if ref != s.Service().String() {
			src.SandboxIndexes = append(src.SandboxIndexes, i)
		}
	}
	p.LiveSource = src
	layer := slices.Index(src.SandboxRefs(), d.String())
	root := slices.Index(src.SandboxRefs(), e.String())
	src.WorkspaceIndexes = map[string][]int{"work": {layer}}
	if _, err := Seal(testMaterial, p); err == nil {
		t.Fatal("index for absent workspace")
	}
	p.WorkspaceStatus = []workspace.FrozenStatus{{Name: "work", State: "attached", Mounts: []workspace.Mount{{Path: "/data"}}}}
	raw, err := Seal(testMaterial, p)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Open(testMaterial, raw)
	if err != nil || got.LiveSource == nil || !slices.Equal(got.LiveSource.WorkspaceIndexes["work"], []int{layer}) {
		t.Fatal("lost disk projection", err)
	}
	for _, bad := range [][]int{nil, {-1}, {2}, {root}, {layer, layer}} {
		src.WorkspaceIndexes["work"] = bad
		if _, err = Seal(testMaterial, p); err == nil {
			t.Fatalf("accepted disk projection %v", bad)
		}
	}
}
