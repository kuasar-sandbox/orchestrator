package orch

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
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
			o, sb, _ := runningWorkspaceFixture(t)
			sb.RunID = "original"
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
			srv := &ctl.Server{Path: path, DiskBindLiveHandler: func(ctx context.Context, r ctl.BindDiskRequest, f []*os.File) error {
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
