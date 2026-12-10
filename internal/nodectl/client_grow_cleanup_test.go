package nodectl

import (
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"testing"
)

func TestDetachedRuntimeClearsOwnGrowDemand(t *testing.T) {
	for _, released := range []bool{false, true} {
		t.Run(map[bool]string{false: "replace", true: "release"}[released], func(t *testing.T) {
			s, r, _ := reviewAccountPair(t)
			s.mu.Lock()
			defer s.mu.Unlock()
			s.failDemandLocked("grow:"+r.SandboxID, r.SandboxID, r.Token, 64<<20, 0, false, s.pressure.clock())
			if s.protectedLocked("admit:other") == 0 {
				t.Fatal("missing grow protection")
			}
			if _, err := s.detachLocked(r.ClientID, released); err != nil {
				t.Fatal(err)
			}
			if len(s.pressure.demands) != 0 || s.protectedLocked("admit:other") != 0 || s.pressure.beneficiary != "" {
				t.Fatal("departed Runtime retained its SID-keyed demand or protection")
			}
		})
	}
}

func TestOldGenerationCleanupPreservesSuccessorGrowDemand(t *testing.T) {
	s, r, h := reviewAccountPair(t)
	if _, err := s.SplitMemory(r.Token, h.ClientID, r.Revision); err != nil {
		t.Fatal(err)
	}
	next := admitInstance(t, s, accountFixture(t, r.SandboxID, resource.RoleRuntime, "default", 512<<20))
	s.mu.Lock()
	s.failDemandLocked("grow:"+next.SandboxID, next.SandboxID, next.Token, 64<<20, 0, false, s.pressure.clock())
	s.mu.Unlock()
	for _, cid := range []string{h.ClientID, r.ClientID} {
		if _, err := s.EndClient(cid); err != nil {
			t.Fatal(err)
		}
		s.mu.Lock()
		d := s.pressure.demands["grow:"+next.SandboxID]
		valid := d != nil && d.identity == next.Token && s.protectedLocked("admit:other") == 64<<20
		s.mu.Unlock()
		if !valid {
			t.Fatal("old generation cleared successor demand")
		}
	}
	if _, _, err := s.Release(next.Token); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pressure.demands) != 0 || s.protectedLocked("admit:other") != 0 {
		t.Fatal("successor Release retained grow protection")
	}
}
