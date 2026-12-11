package nodectl

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"golang.org/x/sys/unix"
)

func TestHolderRegistrationRetriesInOriginalProcess(t *testing.T) {
	if spec := os.Getenv("KUASAR_REGISTER_RETRY_CHILD"); spec != "" {
		var ids struct {
			Socket, Holder, Runtime string
			Reject                  bool
		}
		if err := json.Unmarshal([]byte(spec), &ids); err != nil {
			t.Fatal(err)
		}
		parent, err := resource.ReadLease(resource.InstanceLeasePath(ids.Socket, ids.Runtime))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		h, err := resource.NewHolderClient(ctx, ids.Socket, ids.Holder, ids.Runtime, parent.Process)
		if ids.Reject {
			var rejected *resource.ControllerError
			if !errors.As(err, &rejected) || rejected.Reason == "resource_retry" {
				t.Fatalf("replacement identity was retried or accepted: %v", err)
			}
			return
		}
		if err != nil {
			t.Fatalf("initial registration: %v", err)
		}
		defer h.Lease.Leave()
		defer h.Client.Close()
		// Re-register through WaitSplit after losing the acknowledged session.
		h.Client.Close()
		a, err := h.WaitSplit(ctx)
		if err != nil {
			t.Fatalf("reconnect registration: %v", err)
		}
		if a.ClientID != ids.Holder || a.Process.PID != os.Getpid() || a.SplitSource != ids.Runtime || a.Memory != 512<<20 {
			t.Fatalf("wrong active account: %+v", a)
		}
		return
	}
	if os.Geteuid() == 0 {
		t.Skip("requires directory read denial")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	s := makeState(8<<30, 0)
	if err := s.SetAccountDirectory(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	socket := filepath.Join(shortTestDir(t), "ctl.sock")
	scope, err := resource.ProcessCgroup(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	a := accountFixture(t, "wire-register-retry", resource.RoleRuntime, "default", 512<<20)
	a.CleanupScope, a.CgroupPath, a.LeasePath = scope, filepath.Join(scope, "vmm"), resource.InstanceLeasePath(socket, a.ClientID)
	r := admitInstance(t, s, a)
	parent, err := resource.CreateLease(resource.Lease{
		Version: resource.InstanceLeaseVersion, ClientID: r.ClientID, SandboxID: r.SandboxID,
		Role: resource.RoleRuntime, PID: os.Getpid(), Process: r.Process, ControllerSocket: socket,
		CgroupPath: r.CgroupPath, CleanupScope: scope, CapacityMemory: 1 << 30, FloorMemory: 256 << 20, StartupMemory: 512 << 20,
		CapacityCPUMilli: 1000, FloorCPUMilli: 1000, ClientFeatures: []string{resource.FeatureClientInstances},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()
	hid, _ := resource.NewClientID()
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	server := &Server{State: s, Inventory: &Inventory{ControllerSocket: socket, CgroupScanPaths: []string{scope}}}
	type result struct {
		requests, failures, pid int
		err                     error
	}
	finished := make(chan result, 1)
	go func() {
		var result result
		defer func() { finished <- result }()
		for {
			conn, err := listener.AcceptUnix()
			if err != nil {
				if !errors.Is(err, net.ErrClosed) {
					result.err = err
				}
				return
			}
			err = func() error {
				defer conn.Close()
				conn.SetDeadline(time.Now().Add(12 * time.Second))
				raw, err := conn.SyscallConn()
				if err != nil {
					return err
				}
				var cred *unix.Ucred
				var credErr error
				if err = raw.Control(func(fd uintptr) { cred, credErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED) }); err != nil {
					return err
				}
				if credErr != nil {
					return credErr
				}
				if result.pid == 0 {
					result.pid = int(cred.Pid)
				}
				if result.pid != int(cred.Pid) && result.requests < 6 {
					return errors.New("retry changed process")
				}
				token := ""
				for {
					req, err := ReadMessage(conn)
					if errors.Is(err, io.EOF) {
						return nil
					}
					if err != nil {
						return err
					}
					var reply *Message
					if req.Type == resource.TypeRegister {
						result.requests++
						fault := result.requests == 1 || result.requests == 2 || result.requests == 4 || result.requests == 5
						if fault {
							if err = os.Chmod(s.accountDirectory, 0300); err != nil {
								return err
							}
						}
						reply = server.handleRegisterInstance(conn, int(cred.Pid), req, &token)
						if fault {
							if err = os.Chmod(s.accountDirectory, 0700); err != nil {
								return err
							}
							if reply.Type != TypeError {
								return errors.New("ACK preceded durable registration")
							}
							result.failures++
							pending, ok := s.ClientSnapshot(hid)
							// Reconnect attempts may retain the previous acknowledged token.
							if !ok || pending.Process.PID != result.pid || pending.ReservationMemory != 0 || result.requests < 3 && pending.Token != "" {
								return errors.New("pending account lost its identity or acquired charge")
							}
						}
						if result.requests == 6 {
							if _, err = s.SplitMemory(r.Token, hid, r.Revision); err != nil {
								return err
							}
						}
					} else {
						reply = server.dispatch(conn, int(cred.Pid), req, &token)
					}
					if err := WriteMessage(conn, reply); err != nil {
						return err
					}
				}
			}()
			if err != nil {
				result.err = err
				return
			}
		}
	}()
	spec, err := json.Marshal(struct {
		Socket, Holder, Runtime string
		Reject                  bool
	}{socket, hid, r.ClientID, false})
	if err != nil {
		t.Fatal(err)
	}
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestHolderRegistrationRetriesInOriginalProcess$", "-test.timeout=12s")
	child.Env = append(os.Environ(), "KUASAR_REGISTER_RETRY_CHILD="+string(spec))
	output, childErr := child.CombinedOutput()
	if childErr == nil {
		spec, _ = json.Marshal(struct {
			Socket, Holder, Runtime string
			Reject                  bool
		}{socket, hid, r.ClientID, true})
		replacement := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestHolderRegistrationRetriesInOriginalProcess$", "-test.timeout=12s")
		replacement.Env = append(os.Environ(), "KUASAR_REGISTER_RETRY_CHILD="+string(spec))
		var replacementOutput []byte
		replacementOutput, childErr = replacement.CombinedOutput()
		output = append(output, replacementOutput...)
	}
	listener.Close()
	got := <-finished
	if childErr != nil {
		t.Fatalf("original process failed after recoverable registration: %v\n%s", childErr, output)
	}
	if got.err != nil || got.requests != 7 || got.failures != 4 || got.pid != child.Process.Pid {
		t.Fatalf("wire retry sequence: %+v", got)
	}
	h, found := s.ClientSnapshot(hid)
	source, _ := s.ClientSnapshot(r.ClientID)
	if !found || h.Process.PID != got.pid || h.Phase != resource.PhaseActive || h.ReservationMemory != r.ReservationMemory ||
		source.ReservationMemory != 0 || len(s.SweepSnapshot()) != 2 || s.ResourceSnapshot().Reserved.MemoryBytes != r.ReservationMemory {
		t.Fatalf("retries duplicated/lost charge: H=%+v R=%+v", h, source)
	}
	disk, err := (clientAccountStore{s.accountDirectory}).read(r.SandboxID)
	if err != nil || len(disk.Clients) != 2 {
		t.Fatalf("durable retry accounts: %+v %v", disk, err)
	}
}
