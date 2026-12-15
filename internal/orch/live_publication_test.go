package orch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/configresolve"
	"github.com/kuasar-sandbox/orchestrator/internal/launcher"
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"github.com/kuasar-sandbox/orchestrator/internal/livewire"
	"github.com/kuasar-sandbox/orchestrator/internal/migrationtoken"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

// Exercise the actual launcher and publisher without installing a template on
// the test machine. Each transient unit has a fresh session ID.
type transientPublisher struct {
	*launcher.Systemd
	binary string
}

func (u *transientPublisher) Start(ctx context.Context, unit string) error {
	id := strings.TrimSuffix(strings.TrimPrefix(unit, "sandbox-live-publish@"), ".service")
	return exec.CommandContext(ctx, "systemd-run", "--quiet", "--collect", "--service-type=exec", "--unit="+unit, u.binary, "serve-live", id).Run()
}

func TestManagedLiveSystemd(t *testing.T) {
	binaries := os.Getenv("KUASAR_LIVE_E2E_BIN")
	if binaries == "" {
		t.Skip("requires built node-ctl and sandbox-ctl and a local systemd manager")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	o, sb, apiKey := runningWorkspaceFixture(t)
	ctl := filepath.Join(binaries, "node-ctl")
	o.SetExecutables(configresolve.ExecutablesForNodeCtl(ctl))
	system, err := launcher.NewSystemd(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer system.Close()
	o.lc = &transientPublisher{system, ctl}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := &o.cfg.Checkpoint.LiveListen
	cfg.Enabled, cfg.Addr, cfg.AdvertisedAddr = true, listener.Addr().String(), listener.Addr().String()
	listener.Close()
	cfg.Defaults()
	stop, err := o.StartLiveService(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	dir := filepath.Join(sb.BaseDir, "checkpoint")
	if err = os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	sink := snapshot.NewFileSink(dir, "owner", nil, false, nil)
	defer sink.Close()
	data := bytes.Repeat([]byte{0x51}, 8192)
	base, _, err := sink.AbsorbOverlay(ctx, bytes.NewReader(data), nil)
	if err != nil {
		t.Fatal(err)
	}
	key := strings.Repeat("a", 64)
	mounts := []rtconfig.MountConfig{{Type: "disk", Source: "work", Target: "/data", Subpath: "project"}, {Type: "disk", Source: "work", Target: "/output", Subpath: "out"}, {Type: "disk", Source: "reserved", Target: "/reserved"}}
	declarations := `[{"name":"work","mounts":[{"path":"/data","subpath":"project"},{"path":"/output","subpath":"out"}]},{"name":"reserved","mounts":[{"path":"/reserved"}]},{"name":"orphan","mounts":[{"path":"/stale"}],"disk":{"migrationToken":"ignored"}}]`
	portable := rtconfig.PortableSandboxConfig{
		Version: 2, Resources: rtconfig.PortableResourcesConfig{Capacity: rtconfig.CapacityConfig{CPU: 1, Memory: "1GiB"}, Allocatable: rtconfig.AllocatableConfig{CPU: 1, Memory: "1GiB"}},
		Boot:   rtconfig.PortableBootConfig{Kernel: "file://kernel@digest:" + key, Runtime: "file://runtime@digest:" + key, Root: rtconfig.PortableRootConfig{Base: "self"}, Disks: []rtconfig.PortableDiskConfig{{Name: "work", PureBlock: true, PortableRootConfig: rtconfig.PortableRootConfig{Base: base}}, {Name: "reserved", Slot: &rtconfig.DiskSlotConfig{}}}},
		Launch: rtconfig.PortableLaunchConfig{Workdir: "/", Restart: "never"}, Mounts: mounts, Metadata: map[string]string{workspace.Namespace: declarations},
	}
	raw, err := rtconfig.MarshalPortableSandboxConfig(&portable)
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
	sb.State = types.StatePausing
	if err = o.st.Put(ctx, sb); err != nil {
		t.Fatal(err)
	}
	source := types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: ref}
	if ok, err := o.st.CommitPaused(ctx, sb.ID, sb.RunID, source, "same"); !ok || err != nil {
		t.Fatal(ok, err)
	}
	opts := api.LiveExportOptions{CheckpointID: "same", Disk: "work", MaxSessions: 1}
	value, err := o.PublishCheckpoint(ctx, apiKey, sb.ID, opts)
	if err != nil {
		t.Fatal("publish disk", err)
	}
	disk := value.(types.LiveWorkspaceResult)
	mat := migrationtoken.KeyMaterial{APISecret: sb.APISecret, ManifestKey: sb.ManifestKey}
	d, origin, err := migrationtoken.OpenAnyWorkspace(ctx, mat, disk.Result)
	if err != nil {
		t.Fatal(err)
	}
	opts.Disk = ""
	whole, err := o.PublishCheckpoint(ctx, apiKey, sb.ID, opts)
	if err != nil {
		t.Fatal("publish whole", err)
	}
	payload, err := migrationtoken.Open(mat, whole.(types.LiveExportResult).Result)
	if err != nil || payload.LiveSource.ExportID != origin.ExportID {
		t.Fatal("different plan", err)
	}
	opts.ToTemplate = true
	v, err := o.PublishCheckpoint(ctx, apiKey, sb.ID, opts)
	if err != nil {
		t.Fatal("template", err)
	}
	tmpl, err := types.ParseTemplateID(v.(types.LiveExportResult).Result)
	if err != nil {
		t.Fatal(err)
	}
	route, _, err := livesource.ParseLocator(tmpl.Ref, false)
	if err != nil || route != origin.Route {
		t.Fatal("template route")
	}
	if err = o.DeleteCheckpoint(ctx, apiKey, sb.ID, "same"); !errors.Is(err, types.ErrLiveProtected) {
		t.Fatal("not protected", err)
	}
	req := livewire.Request{Authority: route.Address, ExportID: route.ExportID, View: "workspace", Disk: "work"}
	conn, rawView, err := livewire.Dial(ctx, req, sb.APISecret)
	if err != nil {
		t.Fatal("connect workspace", err)
	}
	defer conn.Close()
	var view liveDiskView
	if err = json.Unmarshal(rawView, &view); err != nil || view.Disk.Base != d.Base {
		t.Fatal("disk view", err)
	}
	if _, _, err = livewire.Dial(ctx, req, sb.APISecret); !errors.Is(err, livewire.ErrBusy) {
		t.Fatal("limit", err)
	}
	if err = o.WithdrawCheckpoint(ctx, apiKey, sb.ID, "same"); err != nil {
		t.Fatal(err)
	}
	if err = o.DeleteCheckpoint(ctx, apiKey, sb.ID, "same"); err != nil {
		t.Fatal(err)
	}
	rows, err := o.ListCheckpoints(ctx, apiKey, sb.ID)
	if err != nil || len(rows) != 1 || !rows[0].Deleting || rows[0].LiveSessions != 1 {
		t.Fatal("delete", rows, err)
	}
	var customer [32]byte
	for i := range customer {
		customer[i] = 0xaa
	}
	client, err := live.NewSession(ctx, conn, customer, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	reader, err := client.Open(ctx, d.Base, false)
	if err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err = reader.ReadAt(ctx, b[:], 4097); err != nil || b[0] != 0x51 {
		t.Fatal("cold read", b, err)
	}
	reader.Close()
	client.Close()
	conn.Close()
	for {
		rows, err = o.ListCheckpoints(ctx, apiKey, sb.ID)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) == 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("session did not retire", rows)
		case <-time.After(100 * time.Millisecond):
		}
	}
}
