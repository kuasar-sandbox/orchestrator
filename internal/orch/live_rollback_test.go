package orch

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/orchestrator/internal/types"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
)

func TestLiveCreateRollbackOnlyOwnUnusedReceivers(t *testing.T) {
	dir := t.TempDir()
	o := migrationOrchestrator(t, dir, []byte("runtime"))
	ctx := t.Context()
	sb := migrationSandbox(t, dir, "interrupted-create", strings.Repeat("6", 64), "")
	sb.State, sb.LaunchMode, sb.ResumeSource = types.StateStarting, types.LaunchMemory, types.ResumeSource{}
	sb.Import = &types.ImportState{}
	size := int64(8192)
	disk := rtconfig.DiskV1{Kind: "disk", Version: 1, Size: &size, Base: "manifest://" + strings.Repeat("1", 64)}
	for _, name := range []string{"existing", "fresh", "shared"} {
		sb.Import.Disks = append(sb.Import.Disks, types.LiveDiskBinding{Name: name, Alias: name, Disk: disk})
	}
	store, err := holder.NewStore(filepath.Join(sb.BaseDir, "checkpoint"))
	if err != nil {
		t.Fatal(err)
	}
	add := func(name, endpoint string) {
		t.Helper()
		b, err := store.Binding(name, endpoint, "test", true)
		if err != nil {
			t.Fatal(err)
		}
		record := holder.Record{Version: holder.Version, Owner: b.ID, ID: name, Origin: holder.Origin{Kind: "live", Ref: "live:" + name, Binding: b.ID}}
		claim, err := store.Claim([]holder.Record{record}, false)
		if err != nil {
			t.Fatal(err)
		}
		if err = claim.Close(); err != nil {
			t.Fatal(err)
		}
	}
	add("existing", "fd")
	add("another", "same")
	if err := o.st.Put(ctx, sb); err != nil {
		t.Fatal(err)
	}
	sb.Import.Create, err = trackLiveCreate(sb)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.st.SaveImport(ctx, sb); err != nil {
		t.Fatal(err)
	}
	add("shared", "same")
	add("fresh", "fd")
	add("unrelated", "fd")
	// Discard all launch-local state and read only the encrypted starting row.
	recovered, err := o.st.Get(ctx, sb.ID)
	if err != nil || recovered.Import.Create == nil {
		t.Fatal("lost receiver journal", err)
	}
	assigned := cloneSandbox(recovered)
	assigned.RunID = "already-assigned"
	resuming := cloneSandbox(recovered)
	resuming.ResumeSource = types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: "manifest://" + strings.Repeat("1", 64)}
	for _, protected := range []*types.Sandbox{assigned, resuming} {
		if err := o.rollbackLiveCreate(ctx, protected); err != nil {
			t.Fatal(err)
		}
		if record, err := store.Read("fresh"); err != nil || record.Deleting || record.Deleted {
			t.Fatal("retired protected receiver", err)
		}
	}
	for range 2 {
		if err := o.rollbackLiveCreate(ctx, recovered); err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{"existing", "another", "shared", "fresh", "unrelated"} {
			record, err := store.Read(id)
			if err != nil || record.Deleted != (id == "fresh") || record.Deleting != record.Deleted {
				t.Fatal(id, record.Deleting, record.Deleted, err)
			}
		}
	}
}
