package nodectl

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

type holderWireSpec struct{ Directory, Socket, Runtime, Holder, Successor, Mode string }

func wireWrite(t *testing.T, path string, value any) {
	t.Helper()
	b, err := json.Marshal(value)
	if err == nil {
		err = os.WriteFile(path, b, 0600)
	}
	if err != nil {
		t.Fatal(err)
	}
}
func wireWait(t *testing.T, ctx context.Context, path string) []byte {
	t.Helper()
	for {
		b, err := os.ReadFile(path)
		if err == nil {
			return b
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", path, ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// Real authenticated sessions, actual process leases and systemd scope moves.
// The same SID has R0, H0 and R1 across a controller restart; R0's stale token
// cannot release R1, and H0's early content end cannot settle its quota.
func TestHolderWireSystemdRestart(t *testing.T) {
	if os.Getenv("KUASAR_HOLDER_WIRE_SYSTEMD") != "1" {
		t.Skip("explicit disposable systemd host required")
	}
	if os.Geteuid() != 0 {
		t.Fatal("root required")
	}
	for _, mode := range []string{"split", "before-split"} {
		t.Run(mode, func(t *testing.T) {
			dir := shortTestDir(t)
			r0, _ := resource.NewClientID()
			h0, _ := resource.NewClientID()
			r1, _ := resource.NewClientID()
			spec := holderWireSpec{dir, filepath.Join(dir, "ctl.sock"), r0, h0, r1, mode}
			specPath := filepath.Join(dir, "spec.json")
			wireWrite(t, specPath, spec)
			unit0 := "kuasar-holder-wire-" + r0 + ".service"
			unit1 := "kuasar-holder-wire-" + r1 + ".service"
			t.Cleanup(func() { exec.Command("systemctl", "stop", unit0, unit1, "kuasar-holder-"+h0+".scope").Run() })
			scan := []string{filepath.Join("/sys/fs/cgroup/system.slice", unit0), filepath.Join("/sys/fs/cgroup/system.slice", unit1)}
			var server *Server
			var stop func()
			start := func() {
				state := NewState(8<<30, 8000, 0, 0, Watermarks{LowFactor: .7, HighFactor: .85, EmergencyFactor: .05, StartupFactor: .5})
				admission := NewAdmissionController(AdmissionPolicy{Rate: 100, Burst: 100, StartupTTL: time.Minute, QueueTTL: time.Minute, QueueMaxDepth: 64})
				admission.SetWiring(state, nil, func(*PendingAdmit) (*Message, error) { return nil, nil })
				server = &Server{Path: spec.Socket, State: state, Admission: admission, Inventory: &Inventory{ControllerSocket: spec.Socket, CgroupScanPaths: scan}, Logf: t.Logf}
				if err := server.Listen(); err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan struct{})
				srv := server
				go func() { defer close(done); srv.Serve(ctx) }()
				stop = func() {
					for _, r := range srv.State.SweepSnapshot() {
						if r.Conn != nil {
							r.Conn.Close()
						}
					}
					cancel()
					srv.Stop()
					select {
					case <-done:
					case <-time.After(5 * time.Second):
						t.Error("controller did not join")
					}
				}
			}
			start()
			defer func() { stop() }()
			ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
			defer cancel()
			launch := func(role, unit string) {
				out, err := exec.Command("systemd-run", "--quiet", "--unit="+unit, "--property=Type=exec", "--property=Delegate=yes", "--property=KillMode=control-group", "--property=TimeoutStopSec=2s", "--setenv=HOLDER_WIRE_SPEC="+specPath, "--setenv=HOLDER_WIRE_ROLE="+role, os.Args[0], "-test.run=^TestHolderWireChild$", "-test.timeout=40s").CombinedOutput()
				if err != nil {
					t.Fatalf("service: %v %s", err, out)
				}
			}
			launch("runtime", unit0)
			if mode == "before-split" {
				var peer resource.ProcessIdentity
				json.Unmarshal(wireWait(t, ctx, filepath.Join(dir, "pending-h")), &peer)
				if out, err := exec.Command("systemctl", "stop", unit0).CombinedOutput(); err != nil {
					t.Fatalf("stop: %v %s", err, out)
				}
				if alive, err := peer.Alive(); err != nil || alive {
					t.Fatalf("pre-Split child survived R scope: %t %v", alive, err)
				}
				stop()
				start()
				sweeper := &IdleSweeper{State: server.State, Inventory: server.Inventory, Allocator: NewAllocator(AllocatorPolicy{}), Admission: server.Admission, Logf: t.Logf}
				sweeper.sweep()
				if got := server.State.ResourceSnapshot().Reserved.MemoryBytes; got != 0 {
					t.Fatalf("dead startup scope retained %d bytes", got)
				}
				return
			}
			var peer resource.ProcessIdentity
			json.Unmarshal(wireWait(t, ctx, filepath.Join(dir, "ready-h")), &peer)
			if path, err := resource.ProcessCgroup(peer.PID); err != nil || path != resource.HolderScopePath(h0) {
				t.Fatalf("ready before separation: %s %v", path, err)
			}
			launch("successor", unit1)
			wireWait(t, ctx, filepath.Join(dir, "ready-r1"))
			if got := server.State.ResourceSnapshot().Reserved.MemoryBytes; got != 1<<30 {
				t.Fatalf("R1 overwrote H0: %d", got)
			}
			stop()
			start()
			if got := server.State.ResourceSnapshot().Reserved.MemoryBytes; got != (1<<30)+(512<<20) {
				t.Fatalf("restart did not restore active capacity plus fixed H0: %d", got)
			}
			wireWrite(t, filepath.Join(dir, "end-h"), true)
			for {
				a, ok, err := server.State.ClientAccount("wire-sid", h0)
				if err != nil {
					t.Fatal(err)
				}
				if ok && a.Phase == resource.PhaseEnded && a.Memory == 512<<20 {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatalf("H0 did not wait for R0: %+v", a)
				case <-time.After(10 * time.Millisecond):
				}
			}
			wireWrite(t, filepath.Join(dir, "end-r"), true)
			wireWait(t, ctx, filepath.Join(dir, "released-r"))
			wireWait(t, ctx, filepath.Join(dir, "released-h"))
			if got := server.State.ResourceSnapshot().Reserved.MemoryBytes; got != 1<<30 {
				t.Fatalf("old release changed R1: %d", got)
			}
			for _, id := range []string{r0, h0} {
				a, ok, err := server.State.ClientAccount("wire-sid", id)
				if err != nil || !ok || a.Phase != resource.PhaseReleased || a.Memory != 0 {
					t.Fatalf("unsettled CID %s: %+v %v", id, a, err)
				}
			}
			wireWrite(t, filepath.Join(dir, "end-r1"), true)
			wireWait(t, ctx, filepath.Join(dir, "released-r1"))
			if got := server.State.ResourceSnapshot().Reserved.MemoryBytes; got != 0 {
				t.Fatalf("final charge: %d", got)
			}
		})
	}
}

func TestHolderWireChild(t *testing.T) {
	path := os.Getenv("HOLDER_WIRE_SPEC")
	if path == "" {
		t.Skip("integration child")
	}
	var s holderWireSpec
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(b, &s); err != nil {
		t.Fatal(err)
	}
	role := os.Getenv("HOLDER_WIRE_ROLE")
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	self, err := resource.IdentifyProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	if role == "holder" {
		parent, err := resource.ReadLease(resource.InstanceLeasePath(s.Socket, s.Runtime))
		if err != nil {
			t.Fatal(err)
		}
		h, err := resource.NewHolderClient(ctx, s.Socket, s.Holder, s.Runtime, parent.Process)
		if err != nil {
			t.Fatal(err)
		}
		wireWrite(t, filepath.Join(s.Directory, "pending-h"), self)
		a, err := h.WaitSplit(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err = resource.DetachHolder(ctx, a); err != nil {
			t.Fatal(err)
		}
		wireWrite(t, filepath.Join(s.Directory, "ready-h"), self)
		wireWait(t, ctx, filepath.Join(s.Directory, "end-h"))
		if err = h.Release(ctx); err != nil {
			t.Fatal(err)
		}
		wireWrite(t, filepath.Join(s.Directory, "released-h"), true)
		return
	}
	scope, err := resource.ProcessCgroup(self.PID)
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"ctl", "vmm"} {
		if err = os.Mkdir(filepath.Join(scope, dir), 0755); err != nil {
			t.Fatal(err)
		}
	}
	if err = os.WriteFile(filepath.Join(scope, "ctl", "cgroup.procs"), []byte(fmt.Sprint(self.PID)), 0600); err != nil {
		t.Fatal(err)
	}
	cid := s.Runtime
	if role == "successor" {
		cid = s.Successor
	}
	features := []string{resource.FeatureClientInstances}
	lease, err := resource.CreateLease(resource.Lease{Version: resource.InstanceLeaseVersion, ClientID: cid, SandboxID: "wire-sid", Role: resource.RoleRuntime, PID: self.PID, Process: self, ControllerSocket: s.Socket, CgroupPath: filepath.Join(scope, "vmm"), CleanupScope: scope, CapacityMemory: 1 << 30, CapacityCPUMilli: 1000, FloorMemory: 128 << 20, FloorCPUMilli: 500, StartupMemory: 512 << 20, ClientFeatures: features})
	if err != nil {
		t.Fatal(err)
	}
	c := &resource.Client{SocketPath: s.Socket, ClientID: cid, SandboxID: "wire-sid"}
	if err = c.ConnectContext(ctx); err != nil {
		t.Fatal(err)
	}
	_, err = c.Admit(resource.AdmitParams{SandboxID: "wire-sid", CapacityMemoryBytes: 1 << 30, CapacityCPU: 1, FloorMemoryBytes: 128 << 20, FloorCPU: .5, StartupBudgetMemory: 512 << 20, CgroupPath: filepath.Join(scope, "vmm"), ClientFeatures: features})
	if err != nil {
		t.Fatal(err)
	}
	if role == "runtime" {
		child := exec.Command(os.Args[0], "-test.run=^TestHolderWireChild$", "-test.timeout=40s")
		child.Env = append(os.Environ(), "HOLDER_WIRE_ROLE=holder")
		child.Stdout = os.Stdout
		child.Stderr = os.Stderr
		if err = child.Start(); err != nil {
			t.Fatal(err)
		}
		go child.Wait()
		wireWait(t, ctx, filepath.Join(s.Directory, "pending-h"))
		if s.Mode == "before-split" {
			wireWait(t, ctx, filepath.Join(s.Directory, "never"))
			return
		}
		a, err := c.InstanceAccount(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for n := 0; n < 2; n++ {
			h, err := c.SplitMemoryContext(ctx, s.Holder, a.Revision)
			if err != nil || h.Memory != 512<<20 {
				t.Fatalf("Split/replay: %+v %v", h, err)
			}
		}
		wireWait(t, ctx, filepath.Join(s.Directory, "end-r"))
	} else {
		wireWrite(t, filepath.Join(s.Directory, "ready-r1"), true)
		wireWait(t, ctx, filepath.Join(s.Directory, "end-r1"))
	}
	// Deliberately reconnect the socket while retaining the pre-restart token.
	// Release must receive session_required and Register this exact CID itself.
	c.Close()
	if err = c.ConnectContext(ctx); err != nil {
		t.Fatal(err)
	}
	if err = c.ReleaseInstance(ctx, "physical cleanup complete"); err != nil {
		t.Fatal(err)
	}
	if err = c.ReleaseInstance(ctx, "same release replay"); err != nil {
		t.Fatal(err)
	}
	c.Close()
	lease.Close()
	suffix := "r"
	if role == "successor" {
		suffix = "r1"
	}
	wireWrite(t, filepath.Join(s.Directory, "released-"+suffix), true)
}
