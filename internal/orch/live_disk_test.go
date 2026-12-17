package orch

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/kuasar-sandbox/orchestrator/internal/configresolve"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"github.com/kuasar-sandbox/orchestrator/internal/migrationtoken"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
)

func TestLiveDiskReconcileWithoutUpstream(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply error
	}{{"accepted", nil}, {"undecided", ctl.ErrDiskPending}, {"absent", ctl.ErrDiskNotFound}} {
		t.Run(tc.name, func(t *testing.T) {
			o, sb, key := runningWorkspaceFixture(t)
			sb.RunID = "original"
			sb.WorkspacePlan = append(sb.WorkspacePlan, workspace.Prepared{Name: "data", Mounts: []workspace.Mount{{Path: "/second"}}})
			root := manifest.NewLiveObjectRef([32]byte{9}).String()
			src := livesource.Source{Route: livesource.Route{ExportID: uuid.NewString(), Address: "localhost:1"}, DiskName: "old", Refs: []string{root}}
			size := int64(8192)
			d := rtconfig.DiskV1{Kind: "disk", Version: 1, Size: &size, Base: root}
			b, err := newLiveDisk("project", d, src, nil)
			if err != nil {
				t.Fatal(err)
			}
			b.Pending, b.Attempt, b.Run = true, ctl.NewBindAttemptID(), sb.RunID
			sb.Import = &types.ImportState{EverRan: true, Disks: []types.LiveDiskBinding{b}}
			if err = o.st.Put(t.Context(), sb); err != nil {
				t.Fatal(err)
			}
			if err = o.st.SaveImport(t.Context(), sb); err != nil {
				t.Fatal(err)
			}
			sb, err = o.st.Get(t.Context(), sb.ID)
			if err != nil || sb.Import == nil || !sb.Import.Disks[0].Pending {
				t.Fatal("saved intent missing", err)
			}
			dir, e := os.MkdirTemp("", "ld-")
			if e != nil {
				t.Fatal(e)
			}
			o.cfg.Paths.RunRoot = dir
			path := o.diskSocket(sb)
			if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { os.RemoveAll(dir) })
			var probes, binds atomic.Int32
			srv := &ctl.Server{Path: path, DiskListHandler: func() (ctl.DiskStateReport, error) {
				capacity := int64(16 << 20)
				return ctl.DiskStateReport{Disks: []ctl.DiskState{{Name: "data", State: "unbound", SizeBytes: &capacity}}}, nil
			}, DiskBindHandler: func(r ctl.BindDiskRequest) error {
				if r.SlotName != "data" {
					t.Errorf("unexpected slot %q", r.SlotName)
				}
				binds.Add(1)
				return nil
			}, DiskBindLiveHandler: func(ctx context.Context, r ctl.BindDiskRequest, f []*os.File) error {
				probes.Add(1)
				if len(f) != 0 || !r.ReconcileOnly || r.ExpectedRunID != b.Run || r.AttemptID != b.Attempt || r.SlotName != b.Name || r.Disk.Identity() != scopedLiveDisk(b).Identity() {
					t.Error("unexpected reconcile")
				}
				return tc.reply
			}}
			if err = srv.Listen(); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- srv.Serve(ctx) }()
			defer func() {
				cancel()
				srv.Stop()
				if e := <-done; e != nil {
					t.Error(e)
				}
			}()
			if tc.reply == ctl.ErrDiskPending {
				binDir := t.TempDir()
				if err = os.WriteFile(filepath.Join(binDir, "sandbox-ctl"), []byte("#!/bin/sh\ncat >/dev/null\n"), 0700); err != nil {
					t.Fatal(err)
				}
				o.SetExecutables(configresolve.ExecutablesForNodeCtl(filepath.Join(binDir, "node-ctl")))
				o.cfg.Sandbox.Boot.WorkspaceDiffTemplate = "mkfs://ext4?size=16MiB"
				if err = o.AttachWorkspace(ctx, sb.ID, key, "data", []byte("{}")); err != nil {
					t.Fatal("independent slot", err)
				}
				if probes.Load() != 0 || binds.Load() != 1 {
					t.Fatal("unrelated reconcile", probes.Load(), binds.Load())
				}
				sb, err = o.st.Get(ctx, sb.ID)
				if err != nil || sb.Import == nil || len(sb.Import.Disks) != 1 || sb.Import.Disks[0].Attempt != b.Attempt || !sb.Import.Disks[0].Pending {
					t.Fatal("other pending bind lost", err)
				}
			}
			err = o.reconcileLiveDisks(ctx, sb)
			if tc.reply == ctl.ErrDiskPending {
				if !errors.Is(err, api.ErrWorkspaceUnavailable) {
					t.Fatal(err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			latest, e := o.st.Get(ctx, sb.ID)
			if e != nil || latest.Import == nil {
				t.Fatal(e)
			}
			bindings := latest.Import.Disks
			if tc.reply == ctl.ErrDiskNotFound {
				if len(bindings) != 0 {
					t.Fatal("retained rejected disk")
				}
			} else if len(bindings) != 1 || bindings[0].Pending != (tc.reply == ctl.ErrDiskPending) || bindings[0].Disk.Base != root {
				t.Fatal("lost saved intent")
			}
		})
	}
}

func TestAttachLiveChecksDeclaredSizeBeforeDial(t *testing.T) {
	for _, tc := range []struct {
		name     string
		capacity int64
		want     error
		dials    int32
	}{
		{"mismatch", 16384, api.ErrWorkspaceConflict, 0},
		{"matching", 8192, api.ErrWorkspaceUnavailable, 1},
		{"dynamic", 0, api.ErrWorkspaceUnavailable, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, sb, _ := runningWorkspaceFixture(t)
			dir, err := os.MkdirTemp("", "slot-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(dir)
			o.cfg.Paths.RunRoot = dir
			path := o.diskSocket(sb)
			if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
				t.Fatal(err)
			}
			var inventory, dials atomic.Int32
			slot := ctl.DiskState{Name: "project", State: "unbound"}
			if tc.capacity != 0 {
				slot.SizeBytes = &tc.capacity
			}
			srv := &ctl.Server{Path: path, DiskListHandler: func() (ctl.DiskStateReport, error) {
				inventory.Add(1)
				return ctl.DiskStateReport{Disks: []ctl.DiskState{slot}}, nil
			}}
			if err = srv.Listen(); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- srv.Serve(ctx) }()
			defer func() {
				cancel()
				srv.Stop()
				if err := <-done; err != nil {
					t.Error(err)
				}
			}()
			publisher, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer publisher.Close()
			go func() {
				if c, err := publisher.Accept(); err == nil {
					dials.Add(1)
					c.Close()
				}
			}()
			root := manifest.NewLiveObjectRef([32]byte{9}).String()
			src := livesource.Source{Route: livesource.Route{ExportID: uuid.NewString(), Address: publisher.Addr().String()}, DiskName: "work", Refs: []string{root}}
			size := int64(8192)
			d := rtconfig.DiskV1{Kind: "disk", Version: 1, Size: &size, Base: root}
			err = o.attachLive(ctx, sb, sb.WorkspacePlan[0], d, src, nil)
			if !errors.Is(err, tc.want) || inventory.Load() != 1 || dials.Load() != tc.dials {
				t.Fatal("attach", err, "queries", inventory.Load(), "dials", dials.Load())
			}
		})
	}
}

func TestAttachLiveSavedCapacity(t *testing.T) {
	o, sb, key := runningWorkspaceFixture(t)
	ctx := t.Context()
	binDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(binDir, "sandbox-ctl"), []byte("#!/bin/sh\ncat >/dev/null\n"), 0700); err != nil {
		t.Fatal(err)
	}
	o.SetExecutables(configresolve.ExecutablesForNodeCtl(filepath.Join(binDir, "node-ctl")))
	root := manifest.NewLiveObjectRef([32]byte{9}).String()
	src := livesource.Source{Route: livesource.Route{ExportID: uuid.NewString(), Address: "127.0.0.1:1"}, DiskName: "work"}
	size := int64(8192)
	d := rtconfig.DiskV1{Kind: "disk", Version: 1, Base: root, Size: &size}
	w := migrationtoken.LiveWorkspace{Kind: "live-workspace", Version: 1, Source: src, Disk: d}
	inventory, err := w.Inventory()
	if err != nil {
		t.Fatal(err)
	}
	b, err := newLiveDisk("project", d, inventory, nil)
	if err != nil {
		t.Fatal(err)
	}
	b.Attempt, b.Run = ctl.NewBindAttemptID(), sb.RunID
	sb.Import = &types.ImportState{EverRan: true, Disks: []types.LiveDiskBinding{b}}
	if err = o.st.SaveImport(ctx, sb); err != nil {
		t.Fatal(err)
	}
	for _, n := range []int64{16384, 8192} {
		w.Disk.Size = &n
		token, err := migrationtoken.SealLiveWorkspace(ctx, migrationtoken.KeyMaterial{APISecret: sb.APISecret, ManifestKey: sb.ManifestKey}, w)
		if err != nil {
			t.Fatal(err)
		}
		body, err := json.Marshal(map[string]string{"migrationToken": token})
		if err != nil {
			t.Fatal(err)
		}
		err = o.AttachWorkspace(ctx, sb.ID, key, "project", body)
		if (n == size && err != nil) || (n != size && !errors.Is(err, api.ErrWorkspaceConflict)) {
			t.Errorf("requested %d for saved %d: %v", n, size, err)
		}
	}
}
