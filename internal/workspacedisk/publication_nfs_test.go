//go:build linux

package workspacedisk

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/migrationtoken"
	"github.com/kuasar-sandbox/orchestrator/internal/reflocation"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandbox"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"golang.org/x/sys/unix"
)

// The production execute -> archive.publish -> PublishDisk path must work on
// a real NFS mount. Setting the environment makes a missing/wrong mount fail.
func TestWorkspacePublicationOnNFS(t *testing.T) {
	mount := os.Getenv("KUASAR_TEST_NFS_DIR")
	if mount == "" {
		t.Skip("set KUASAR_TEST_NFS_DIR to a real NFSv3 mount")
	}
	var fs unix.Statfs_t
	requireWorkspaceIO(t, unix.Statfs(mount, &fs))
	if uint64(fs.Type) != uint64(unix.NFS_SUPER_MAGIC) {
		t.Fatal("target is not NFS")
	}
	target, err := os.MkdirTemp(mount, "workspace-")
	requireWorkspaceIO(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(target) })
	ctx := context.Background()
	cfg, key := workspacePublicationConfig(t)
	source := t.TempDir()
	sink := snapshot.NewFileSink(source, "source", nil, false, nil)
	payload := bytes.Repeat([]byte("workspace"), 131072)
	// Use page-aligned logical capacity.
	payload = payload[:len(payload)/4096*4096]
	layer, _, err := sink.AbsorbOverlay(ctx, bytes.NewReader(payload), nil)
	requireWorkspaceIO(t, err)
	requireWorkspaceIO(t, sink.Close())
	req := savedWorkspaceRequest(t, source, rtconfig.PortableDiskConfig{Name: "work", PureBlock: true, PortableRootConfig: rtconfig.PortableRootConfig{Base: layer}})
	req.ManifestConfig, req.RefLocationParent = cfg, "file://"+target
	type result struct {
		disk rtconfig.DiskV1
		err  error
	}
	results := make(chan result, 8)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out, e := execute(ctx, req, key)
			if e == nil {
				e = out.ValidateExport()
			}
			if e != nil {
				results <- result{err: e}
				return
			}
			if len(out.Report.RemovedRefs) != 0 {
				results <- result{err: os.ErrInvalid}
				return
			}
			results <- result{disk: *out.Disk}
		}()
	}
	wg.Wait()
	close(results)
	var disk rtconfig.DiskV1
	for r := range results {
		requireWorkspaceIO(t, r.err)
		if disk.Base != "" && (disk.Base != r.disk.Base || !slices.Equal(disk.BaseFromRefs, r.disk.BaseFromRefs)) {
			t.Fatal("concurrent publication changed graph")
		}
		disk = r.disk
	}
	ref, err := manifest.ParseRef(disk.Base)
	requireWorkspaceIO(t, err)
	destination, err := reflocation.Resolve(req.RefLocationParent, req.Publication)
	requireWorkspaceIO(t, err)
	entries, err := os.ReadDir(destination.Path)
	requireWorkspaceIO(t, err)
	if len(entries) != 1 || entries[0].Name() != ref.Path || entries[0].Type()&os.ModeSymlink != 0 {
		t.Fatalf("unexpected shared layout: %v", entries)
	}
	path := filepath.Join(destination.Path, ref.Path)
	original, err := os.ReadFile(path)
	requireWorkspaceIO(t, err)
	// A pre-existing corrupt target is never overwritten or removed.
	corrupt := bytes.Clone(original)
	corrupt[len(corrupt)/2] ^= 0x81
	requireWorkspaceIO(t, os.WriteFile(path, corrupt, 0600))
	if _, err := execute(ctx, req, key); err == nil {
		t.Fatal("corrupt existing NFS object reused")
	}
	after, err := os.ReadFile(path)
	requireWorkspaceIO(t, err)
	if !bytes.Equal(after, corrupt) {
		t.Fatal("failed publication modified another object")
	}
	requireWorkspaceIO(t, os.WriteFile(path, original, 0600))
	requireWorkspaceIO(t, os.RemoveAll(source))
	material := migrationtoken.KeyMaterial{APISecret: strings.Repeat("b", 64), ManifestKey: key}
	token, err := migrationtoken.SealWorkspace(material, disk)
	requireWorkspaceIO(t, err)
	input, err := json.Marshal(map[string]string{"migrationToken": token})
	requireWorkspaceIO(t, err)
	restored, locations, _, err := Plan(input, Options{APISecret: material.APISecret, ManifestKey: key, ManifestConfig: cfg, RefLocationParent: req.RefLocationParent})
	requireWorkspaceIO(t, err)
	storage, err := Storage(cfg, key)
	requireWorkspaceIO(t, err)
	defer storage.Close()
	reader, size, template, err := sandbox.OpenDiskV1Source(ctx, restored, storage, locations)
	requireWorkspaceIO(t, err)
	defer reader.Close()
	got := make([]byte, size)
	_, err = reader.ReadAt(got, 0)
	requireWorkspaceIO(t, err)
	if template != "" || !bytes.Equal(got, payload) {
		t.Fatal("published Workspace depended on deleted local source")
	}
	t.Logf("NFS production publication: concurrent=8, objects=%d, bytes=%d; token import and source-independent read passed", len(entries), size)
}
