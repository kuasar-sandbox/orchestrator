package nodectl

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

func registerReplayFixture(t *testing.T) (*State, Reservation, resource.ClientAccount) {
	t.Helper()
	s := makeState(8<<30, 0)
	if err := s.SetAccountDirectory(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	r := admitInstance(t, s, accountFixture(t, "register-replay", resource.RoleRuntime, "default", 512<<20))
	h := accountFixture(t, r.SandboxID, resource.RoleHolder, "default", 0)
	h.Phase, h.SourceClientID = resource.PhasePending, r.ClientID
	return s, r, h
}

func denyAccountDirectorySync(t *testing.T, s *State) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("requires directory read denial")
	}
	if err := os.Chmod(s.accountDirectory, 0300); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(s.accountDirectory, 0700) })
}

func TestHolderRegisterRetriesVisibleAccountAfterDirectorySyncFailure(t *testing.T) {
	for _, diskOnly := range []bool{false, true} {
		t.Run(map[bool]string{false: "tracked", true: "disk-only"}[diskOnly], func(t *testing.T) {
			s, r, h := registerReplayFixture(t)
			scope, err := resource.ProcessCgroup(os.Getpid())
			if err != nil {
				t.Fatal(err)
			}
			s.mu.Lock()
			s.byCID[r.ClientID].CleanupScope = scope
			s.byCID[r.ClientID].CgroupPath = filepath.Join(scope, "vmm")
			s.mu.Unlock()
			h.CleanupScope, h.CgroupPath = scope, resource.HolderScopePath(h.ClientID)
			socket := filepath.Join(shortTestDir(t), "control.sock")
			h.LeasePath = resource.InstanceLeasePath(socket, h.ClientID)
			lease, err := resource.CreateLease(resource.Lease{
				Version: resource.InstanceLeaseVersion, ClientID: h.ClientID, Role: h.Role, Process: h.Process, SourceClientID: r.ClientID,
				SandboxID: r.SandboxID, PID: os.Getpid(), ControllerSocket: socket, CgroupPath: h.CgroupPath, CleanupScope: h.CleanupScope,
				ClientFeatures: []string{resource.FeatureClientInstances},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer lease.Close()
			server := &Server{State: s, Inventory: &Inventory{ControllerSocket: socket, CgroupScanPaths: []string{scope}}}
			denyAccountDirectorySync(t, s)
			if _, err := s.RegisterHolder(h, "not-acknowledged", nil); !errors.Is(err, os.ErrPermission) {
				t.Fatalf("post-rename failure: %v", err)
			}
			disk, err := (clientAccountStore{s.accountDirectory}).read(r.SandboxID)
			if err != nil || disk.Clients[h.ClientID].Phase != resource.PhasePending {
				t.Fatalf("missing renamed account: %v", err)
			}
			tracked, found := s.ClientSnapshot(h.ClientID)
			if !diskOnly && (!found || tracked.ReservationMemory != 0 || tracked.Token != "") {
				t.Fatal("unacknowledged pending child is not conservatively tracked")
			}
			if diskOnly && found {
				// Also recover the disk-only state produced by an earlier controller.
				s.mu.Lock()
				_, err = s.detachLocked(h.ClientID, false)
				s.mu.Unlock()
				if err != nil {
					t.Fatal(err)
				}
			}
			request := &Message{Type: resource.TypeRegister, ClientID: h.ClientID, SandboxID: r.SandboxID, SourceClientID: r.ClientID}
			token := ""
			reply := server.handleRegisterInstance(nil, os.Getpid(), request, &token)
			if reply.Type != TypeError || reply.Reason != "resource_retry" || token != "" {
				t.Fatalf("ACK before durable retry: %+v", reply)
			}
			if err := os.Chmod(s.accountDirectory, 0700); err != nil {
				t.Fatal(err)
			}
			for n := 0; n < 3; n++ {
				reply = server.handleRegisterInstance(nil, os.Getpid(), request, &token)
				if reply.Type != TypeAck || reply.Account == nil || reply.Account.Phase != resource.PhasePending || reply.Account.Memory != 0 || token == "" {
					t.Fatalf("registration retry: type=%s account=%+v error=%s", reply.Type, reply.Account, reply.Msg)
				}
				if len(s.SweepSnapshot()) != 2 || s.ResourceSnapshot().Reserved.MemoryBytes != r.ReservationMemory {
					t.Fatal("pending registration duplicated account or charge")
				}
			}
			wrong := *request
			wrong.SourceClientID, _ = resource.NewClientID()
			if reply := server.handleRegisterInstance(nil, os.Getpid(), &wrong, &token); reply.Type != TypeError || reply.Reason == "resource_retry" {
				t.Fatal("retry accepted another source")
			}
			changed := h
			changed.CleanupScope = filepath.Join(scope, "another")
			if _, err := s.RegisterHolder(changed, "invalid", nil); err == nil {
				t.Fatal("retry accepted another cleanup scope")
			}
		})
	}
}

func TestFailedHolderRegistrationRemainsSweepable(t *testing.T) {
	s, r, h := registerReplayFixture(t)
	if os.Geteuid() == 0 {
		t.Skip("requires directory read denial")
	}
	child := exec.Command("sleep", "30")
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = child.Process.Kill(); _ = child.Wait() }()
	var err error
	h.Process, err = resource.IdentifyProcess(child.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	denyAccountDirectorySync(t, s)
	if _, err := s.RegisterHolder(h, "not-acknowledged", nil); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("post-rename failure: %v", err)
	}
	if err := os.Chmod(s.accountDirectory, 0700); err != nil {
		t.Fatal(err)
	}
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = child.Wait()
	sweeper := &IdleSweeper{State: s, Inventory: &Inventory{}, Allocator: NewAllocator(AllocatorPolicy{}),
		Admission: NewAdmissionController(AdmissionPolicy{}), Heartbeat: time.Nanosecond, StartupTTL: time.Hour, Logf: t.Logf}
	sweeper.sweep()
	if _, found := s.ClientSnapshot(h.ClientID); found {
		t.Fatal("dead pending child survived ordinary sweep")
	}
	if s.ResourceSnapshot().Reserved.MemoryBytes != r.ReservationMemory {
		t.Fatal("child death released source memory")
	}
	if _, err := s.EndClient(r.ClientID); err != nil {
		t.Fatalf("disk-only pending child blocked source cleanup: %v", err)
	}
	if s.ResourceSnapshot().Reserved.MemoryBytes != 0 {
		t.Fatal("source charge leaked")
	}
}

func TestHolderRegistrationReplayReconcilesPersistedSplit(t *testing.T) {
	s, r, h := reviewAccountPair(t)
	store := clientAccountStore{s.accountDirectory}
	// Model a Split whose durable replacement is visible before its State update.
	if _, err := store.update(r.SandboxID, func(a *clientAccounts) error {
		_, err := a.split(r.ClientID, h.ClientID, r.Revision)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	got, err := s.RegisterHolder(h, "reconnected", nil)
	if err != nil || got.Phase != resource.PhaseActive || got.ReservationMemory != r.ReservationMemory {
		t.Fatalf("registration did not reconcile committed Split: %+v %v", got, err)
	}
	source, _ := s.ClientSnapshot(r.ClientID)
	if source.Phase != resource.PhaseRetiring || source.ReservationMemory != 0 || s.ResourceSnapshot().Reserved.MemoryBytes != r.ReservationMemory {
		t.Fatal("registration added H charge without reconciling R")
	}
	next := admitInstance(t, s, accountFixture(t, r.SandboxID, resource.RoleRuntime, "default", 512<<20))
	s.mu.Lock()
	err = s.replaceReservationMemoryLocked(s.byCID[next.ClientID], 256<<20)
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	for n := 0; n < 3; n++ {
		if _, err := s.RegisterHolder(h, "again", nil); err != nil {
			t.Fatal(err)
		}
		if s.ResourceSnapshot().Reserved.MemoryBytes != r.ReservationMemory+(256<<20) {
			t.Fatal("registration replay overwrote successor budget")
		}
	}
	if _, err := s.EndClient(h.ClientID); err != nil {
		t.Fatal(err)
	}
	got, err = s.RegisterHolder(h, "ended", nil)
	if err != nil || got.Phase != resource.PhaseEnded {
		t.Fatalf("registration revived ended holder: %+v %v", got, err)
	}
}
