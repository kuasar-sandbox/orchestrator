package nodectl

import (
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"os"
	"path/filepath"
	"testing"
)

func TestDeferredVMMInventoryDoesNotDuplicateHolderCharge(t *testing.T) {
	directory, root := t.TempDir(), t.TempDir()
	cgroup := filepath.Join(root, "old-run.service", "vmm")
	writeFakeCgroup(t, cgroup, "536870912", os.Getpid())
	state := makeState(8<<30, 0)
	if err := state.SetAccountDirectory(directory); err != nil {
		t.Fatal(err)
	}
	a := accountFixture(t, "sid", resource.RoleRuntime, "default", 256<<20)
	a.CgroupPath = cgroup
	a.CleanupScope = filepath.Dir(cgroup)
	runtime := admitInstance(t, state, a)
	h := accountFixture(t, "sid", resource.RoleHolder, "default", 0)
	h.Phase = resource.PhasePending
	h.SourceClientID = runtime.ClientID
	if _, err := state.RegisterHolder(h, "holder", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := state.SplitMemory(runtime.Token, h.ClientID, runtime.Revision); err != nil {
		t.Fatal(err)
	}
	recovered := makeState(8<<30, 0)
	recovered.SetAccountDirectory(directory)
	inventory := &Inventory{CgroupScanPaths: []string{root}, Pool: Resources{MemoryBytes: 8 << 30}, Logf: t.Logf}
	pids := map[int]bool{}
	if err := inventory.recoverClientAccounts(recovered, pids); err != nil {
		t.Fatal(err)
	}
	if err := inventory.scanCgroups(recovered, pids); err != nil {
		t.Fatal(err)
	}
	if got := recovered.ResourceSnapshot(); got.Reserved.MemoryBytes != 256<<20 || got.Reserved.CPUMilli != 0 {
		t.Fatalf("duplicate recovery: %+v", got)
	}
	source, ok := recovered.ClientSnapshot(runtime.ClientID)
	if !ok || source.ReservationMemory != 0 || source.Phase != resource.PhaseRetiring {
		t.Fatalf("source restored active quota: %+v", source)
	}
}

func TestDeferredVMMCapabilityEcho(t *testing.T) {
	if resource.HasFeature(featureResponse([]string{resource.FeatureClientInstances}), resource.FeatureDeferredVMMExit) {
		t.Fatal("unsolicited capability")
	}
	if !resource.HasFeature(featureResponse([]string{resource.FeatureClientInstances, resource.FeatureDeferredVMMExit}), resource.FeatureDeferredVMMExit) {
		t.Fatal("missing capability")
	}
}
