package workspacedisk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/orchestrator/internal/migrationtoken"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

func TestWorkspaceSavedDiskHandoff(t *testing.T) {
	for _, mode := range []string{"local", "bundle"} {
		t.Run(mode, func(t *testing.T) { testWorkspaceSavedDiskHandoff(t, mode) })
	}
}

func testWorkspaceSavedDiskHandoff(t *testing.T, mode string) {
	ctx := context.Background()
	dir := t.TempDir()
	key := strings.Repeat("a", 64)
	source := filepath.Join(dir, "source")
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(dir, "manifest.yaml")
	if err := os.WriteFile(configPath, []byte("chunker: {mode: fixed, fixed: {size: 4KiB}}\ncrypto: {chunk: aes, manifest: aes}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var sink snapshot.ArtifactSink = snapshot.NewFileSink(source, "owner", nil, false, nil)
	if mode == "bundle" {
		storage, err := Storage(configPath, key)
		requireWorkspaceIO(t, err)
		defer storage.Close()
		sink, err = snapshot.NewBundleSink(ctx, source, "owner", storage.ManifestConfig(), storage.CustomerKeyFunc(), nil)
		requireWorkspaceIO(t, err)
	}
	defer sink.Close()
	data := bytes.Repeat([]byte{0x31}, 8192)
	base, _, err := sink.AbsorbOverlay(ctx, bytes.NewReader(data), nil)
	if err != nil {
		t.Fatal(err)
	}
	mounts := []rtconfig.MountConfig{{Type: "disk", Source: "work", Target: "/data", Subpath: "project"}, {Type: "disk", Source: "work", Target: "/output", Subpath: "out"}, {Type: "disk", Source: "reserved", Target: "/reserved"}}
	declarations := `[{"name":"work","mounts":[{"path":"/data","subpath":"project"},{"path":"/output","subpath":"out"}]},{"name":"reserved","mounts":[{"path":"/reserved"}]},{"name":"orphan","mounts":[{"path":"/stale"}],"disk":{"migrationToken":"ignored"}}]`
	cfg := rtconfig.PortableSandboxConfig{
		Version: 2, Resources: rtconfig.PortableResourcesConfig{Capacity: rtconfig.CapacityConfig{CPU: 1, Memory: "1GiB"}, Allocatable: rtconfig.AllocatableConfig{CPU: 1, Memory: "1GiB"}},
		Boot:   rtconfig.PortableBootConfig{Kernel: "file://kernel@digest:" + key, Runtime: "file://runtime@digest:" + key, Root: rtconfig.PortableRootConfig{Base: "self"}, Disks: []rtconfig.PortableDiskConfig{{Name: "work", PureBlock: true, PortableRootConfig: rtconfig.PortableRootConfig{Base: base}}, {Name: "reserved", Slot: &rtconfig.DiskSlotConfig{}}}},
		Launch: rtconfig.PortableLaunchConfig{Workdir: "/", Restart: "never"}, Mounts: mounts, Metadata: map[string]string{workspace.Namespace: declarations},
	}
	raw, err := rtconfig.MarshalPortableSandboxConfig(&cfg)
	if err != nil {
		t.Fatal(err)
	}
	e, err := sandboxfile.BuildSource(sparse.Dense(bytes.NewReader(data), uint64(len(data))), nil, raw)
	if err != nil {
		t.Fatal(err)
	}
	ref, path, err := sink.AbsorbSandbox(ctx, e)
	if err != nil {
		t.Fatal(err)
	}
	if err = sink.CommitSandbox(ctx, ref, path); err != nil {
		t.Fatal(err)
	}
	if mode == "bundle" {
		selected, err := manifest.ParseRef(ref)
		requireWorkspaceIO(t, err)
		ref = (manifest.Ref{Scheme: manifest.RefSchemeFile, Path: selected.Path + ".bundle", DigestScheme: "manifest", Digest: selected.Path}).String()
	}
	req := Request{Operation: "list", Source: ref, SourceDir: source, ManifestConfig: configPath, RefLocationParent: "file://" + filepath.Join(dir, "node-a"), Publication: "sandbox-a"}
	t.Run("verify accepted catalog within selected carrier", func(t *testing.T) {
		a, err := openArchive(ctx, req, key)
		requireWorkspaceIO(t, err)
		defer a.close()
		c, err := a.catalog(ctx, false)
		requireWorkspaceIO(t, err)
		if len(c.Status) != 2 || c.Status[0].SizeBytes == nil || *c.Status[0].SizeBytes != int64(len(data)) {
			t.Fatalf("unexpected catalog: %+v", c.Status)
		}
		verify := func() error {
			return VerifyCatalog(ctx, a.storage, a.root, a.config, a.dir, a.locations, a.parent, c.Status)
		}
		requireWorkspaceIO(t, verify())
		*c.Status[0].SizeBytes += 4096
		if err := verify(); err == nil {
			t.Fatal("accepted capacity different from E")
		}
	})
	t.Run("ordinary disk without a Workspace view", func(t *testing.T) {
		ordinaryConfig := cfg
		ordinaryConfig.Metadata = nil
		ordinary, err := rtconfig.MarshalPortableSandboxConfig(&ordinaryConfig)
		if err != nil {
			t.Fatal(err)
		}
		e, err := sandboxfile.BuildSource(sparse.Dense(bytes.NewReader(data), uint64(len(data))), nil, ordinary)
		if err != nil {
			t.Fatal(err)
		}
		ordinarySink := snapshot.NewFileSink(source, "ordinary", nil, false, nil)
		defer ordinarySink.Close()
		r := req
		r.Source, _, err = ordinarySink.AbsorbSandbox(ctx, e)
		if err != nil {
			t.Fatal(err)
		}
		l, err := execute(ctx, r, key)
		if err != nil || len(l.Entries) != 0 || len(l.States) != 0 {
			t.Fatalf("workspace-free E list: %+v, %v", l, err)
		}
		r.Operation, r.Name = "export", "work"
		if _, err = execute(ctx, r, key); !errors.Is(err, artifact.ErrDiskNotFound) {
			t.Fatalf("ordinary data disk export: %v", err)
		}
	})
	list, err := execute(ctx, req, key)
	if err != nil {
		t.Fatal(err)
	}
	if len(list.States) != 2 || list.States[0].Name != "work" || list.States[0].SizeBytes == nil || *list.States[0].SizeBytes != 8192 || list.States[1].State != "unbound" || list.States[1].SizeBytes != nil {
		t.Fatal(list)
	}
	if len(list.Entries) != 2 || list.Entries[0].Name != "work" || list.Entries[1].Name != "reserved" || list.Entries[0].Mounts[1].Path != "/output" {
		t.Fatalf("archived view did not match its native disks and mounts: %+v", list.Entries)
	}
	req.Operation = "export"
	req.Name = "reserved"
	if _, err := execute(ctx, req, key); !errors.Is(err, artifact.ErrDiskUnbound) {
		t.Fatal(err)
	}
	req.Name = "ordinary"
	if _, err := execute(ctx, req, key); !errors.Is(err, artifact.ErrDiskNotFound) {
		t.Fatal(err)
	}
	req.Name = "work"
	req.Mode = "bundle"
	if mode == "bundle" {
		req.Mode = "local"
	}
	result, err := execute(ctx, req, key)
	if err != nil {
		t.Fatal(err)
	}
	d := *result.Disk
	carrier := ".overlay@hmac:"
	if mode == "bundle" {
		carrier = ".bundle@manifest:"
	}
	if strings.Contains(d.Base, dir) || !strings.Contains(d.Base, carrier) || !strings.HasSuffix(d.Base, "@location:sandbox-a") {
		t.Fatal(d)
	}
	m := migrationtoken.KeyMaterial{APISecret: strings.Repeat("b", 64), ManifestKey: key}
	token, err := migrationtoken.SealWorkspace(m, d)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(source); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(dir, "node-a"), filepath.Join(dir, "node-b")); err != nil {
		t.Fatal(err)
	}
	opt := Options{APISecret: m.APISecret, ManifestKey: key, ManifestConfig: configPath, RefLocationParent: "file://" + filepath.Join(dir, "node-b")}
	in, _ := json.Marshal(map[string]string{"migrationToken": token})
	got, loc, err := Resolve(ctx, in, opt)
	if err != nil || got.Base != d.Base {
		t.Fatal(got, err)
	}
	inline, _ := json.Marshal(d)
	if _, _, err := Resolve(ctx, inline, opt); (mode == "bundle" && err != nil) || (mode == "local" && !errors.Is(err, ErrUnauthorized)) {
		t.Fatal("inline authorization changed", err)
	}
	invalid := opt
	invalid.ManifestKey = strings.Repeat("c", 64)
	if _, _, err := Resolve(ctx, inline, invalid); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("another tenant accessed artifact", err)
	}
	for i := 0; i < 2; i++ {
		st, err := Storage(configPath, key)
		if err != nil {
			t.Fatal(err)
		}
		r, err := manifest.ParseRef(got.Base)
		if err != nil {
			t.Fatal(err)
		}
		layer, err := OpenLayer(ctx, st, r, "", loc)
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, len(data))
		n, err := layer.ReadAt(ctx, buf, 0)
		if n != len(data) || !bytes.Equal(buf, data) {
			t.Fatal(n, err)
		}
		if err := errors.Join(layer.Close(), st.Close()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestWorkspaceLiveDependenciesSelectOnlyNamedDisk(t *testing.T) {
	ref := manifest.NewLiveObjectRef([32]byte{7}).String()
	other := manifest.NewLiveObjectRef([32]byte{8}).String()
	cfg := &rtconfig.PortableSandboxConfig{
		Version:  2,
		Metadata: map[string]string{workspace.Namespace: `[{"name":"work","mounts":[{"path":"/data"}]}]`},
		Mounts:   []rtconfig.MountConfig{{Type: "disk", Source: "work", Target: "/data"}},
		Boot: rtconfig.PortableBootConfig{Root: rtconfig.PortableRootConfig{Base: other}, Disks: []rtconfig.PortableDiskConfig{
			{Name: "work", PureBlock: true, PortableRootConfig: rtconfig.PortableRootConfig{Base: "manifest://" + strings.Repeat("a", 64)}},
		}},
	}
	a := workspaceArchive{config: cfg}
	if refs, err := a.liveDependencies(t.Context(), "work", ""); err != nil || len(refs) != 0 {
		t.Fatal("remote-only disk", refs, err)
	}
	cfg.Boot.Disks[0].BaseFromRefs = []string{ref}
	if refs, err := a.liveDependencies(t.Context(), "work", ""); err != nil || len(refs) != 1 || refs[0] != ref {
		t.Fatal("disk input", refs, err)
	}
	if refs, err := a.liveDependencies(t.Context(), "", ""); err != nil || len(refs) != 2 {
		t.Fatal("current root", refs, err)
	}
	if _, err := a.liveDependencies(t.Context(), "absent", ""); !errors.Is(err, artifact.ErrDiskNotFound) {
		t.Fatal("missing selection", err)
	}
}
