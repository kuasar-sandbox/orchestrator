package orch

import (
	"path/filepath"
	"testing"

	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
)

func TestLiveCreateRollbackOnlyOwnUnusedReceivers(t *testing.T) {
	sb := &types.Sandbox{BaseDir: t.TempDir(), Import: &types.ImportState{}}
	for _, name := range []string{"existing", "fresh", "shared"} {
		sb.Import.Disks = append(sb.Import.Disks, types.LiveDiskBinding{Name: name, Alias: name})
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
	work, err := trackLiveCreate(sb)
	if err != nil {
		t.Fatal(err)
	}
	add("shared", "same")
	add("fresh", "fd")
	add("unrelated", "fd")
	for range 2 {
		if err := work.rollback(t.Context()); err != nil {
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
