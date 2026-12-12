package orch

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"golang.org/x/sys/unix"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/checkpointcapture"
	"github.com/kuasar-sandbox/orchestrator/internal/configresolve"
	"github.com/kuasar-sandbox/orchestrator/internal/manifestkey"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

func TestStartupRetainsCommittedGroupBeforeMembersAndReplaysExactIdentity(t *testing.T) {
	ctx := context.Background()
	f := pendingPauseFixture(t)
	stopRetirementWorkers(t, f.o)
	m := retiredTestOwnership(t, f)
	m.Role, m.MemoryID, m.MemoryEpoch, m.GroupID = "", "", 0, ""
	if err := f.o.saveRunOwnership(ctx, m); err != nil {
		t.Fatal(err)
	}
	id, _ := resource.NewClientID()
	process, _ := resource.IdentifyProcess(os.Getpid())
	g := checkpoint.Manifest{Version: 1, ID: id, CheckpointID: m.RetirementCheckpointID, Generation: sandboxfile.NewFrozenGeneration(), SandboxRef: checkpointSandboxRef,
		DirectoryIdentity: "directory", Producer: process, Capture: memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: m.TaskID, InstanceID: m.RetirementInstanceID, RunID: m.RunID}, OperationID: m.RetirementOperationID},
		Disks: []checkpoint.Disk{{ID: checkpoint.DiskID(id, "root"), Name: "root", Role: "overlay", Generation: 1, Info: diffstore.Info{DiffID: "root", BaseID: "base", LogicalSize: 4096}, Data: checkpoint.FileIdentity{Inode: 1}}}}
	dir := filepath.Join(m.RetirementBaseDir, "checkpoint")
	if err := checkpoint.Commit(dir, g); err != nil {
		t.Fatal(err)
	}
	for _, restart := range []bool{false, true} {
		if restart {
			if err := f.o.restoreResourcePlacements(ctx, nil); err != nil {
				t.Fatal(err)
			}
		}
		c, err := f.o.readRunCapture(ctx, m)
		if err != nil || c == nil || !c.Committed || c.GroupID != id || c.FileReady {
			t.Fatalf("commit lost across recovery: %+v %v", c, err)
		}
		saved, found, err := f.o.st.RunPoolOwnership(ctx, m.RunID)
		if err != nil || !found || saved.RetirementOperationID != m.RetirementOperationID {
			t.Fatalf("intent lost: %+v %v", saved, err)
		}
	}
	if err := g.EnsureMembers(dir); err != nil {
		t.Fatal(err)
	}
	records, _ := holder.NewStore(dir)
	if err := records.Update(id, id, func(r *holder.Record) error { r.ExecutionRetired = true; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := f.o.restoreResourcePlacements(ctx, nil); err != nil {
		t.Fatal(err)
	}
	recovered, found, err := f.o.st.RunPoolOwnership(ctx, m.RunID)
	if err != nil || !found || recovered.Role != store.RunRoleCheckpointHolder || recovered.GroupID != id || !recovered.ValidCaptureHolder() {
		t.Fatalf("startup role lost group: %+v %v", recovered, err)
	}
	first := runRetirementEvent(recovered)
	if !first.Valid() || first.MemoryID != "" {
		t.Fatalf("invalid disk-only retirement event: %+v", first)
	}
	// Repeated startup must give a reconnecting parent the same event identity.
	if err := f.o.restoreResourcePlacements(ctx, nil); err != nil {
		t.Fatal(err)
	}
	again, _, _ := f.o.st.RunPoolOwnership(ctx, m.RunID)
	if got := runRetirementEvent(again); got != first {
		t.Fatalf("retirement event changed: %+v -> %+v", first, got)
	}
}

func TestConfiguredCaptureHelper(t *testing.T) {
	if os.Getenv("ORCH_CAPTURE_HELPER") == "" {
		return
	}
	if err := checkpointcapture.Serve(context.Background(), os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(0)
}

func TestManagedCaptureRecoveryCompletesPauseBeforeConsumerOpen(t *testing.T) {
	for _, scenario := range []struct{ encrypted, stale, missing, wrongKey, memory bool }{
		{}, {missing: true}, {encrypted: true}, {encrypted: true, missing: true}, {encrypted: true, stale: true}, {encrypted: true, wrongKey: true},
		{memory: true}, {memory: true, missing: true}, {memory: true, encrypted: true}, {memory: true, encrypted: true, missing: true}, {memory: true, encrypted: true, wrongKey: true},
	} {
		t.Run(fmt.Sprintf("memory=%t/encrypted=%t/stale=%t/missing=%t/wrongKey=%t", scenario.memory, scenario.encrypted, scenario.stale, scenario.missing, scenario.wrongKey), func(t *testing.T) {
			ctx := context.Background()
			f := pendingPauseFixture(t)
			stopRetirementWorkers(t, f.o)
			m := retiredTestOwnership(t, f)
			m.Role, m.MemoryID, m.MemoryEpoch, m.GroupID = "", "", 0, ""
			m.RetainCheckpoint = true
			if err := f.o.saveRunOwnership(ctx, m); err != nil {
				t.Fatal(err)
			}
			dir := filepath.Join(m.RetirementBaseDir, "checkpoint")
			if err := os.MkdirAll(filepath.Join(dir, "diffs"), 0700); err != nil {
				t.Fatal(err)
			}
			opts := diffstore.Options{DiffID: "root", BaseID: "base", LogicalSize: 4096}
			if scenario.encrypted {
				key, keyErr := manifestkey.Resolve(ctx, f.sb.ManifestKey)
				if keyErr != nil {
					t.Fatal(keyErr)
				}
				if scenario.wrongKey && !scenario.memory {
					key = [32]byte{1, 2, 3}
				}
				opts.Key = &key
			}
			disk, err := diffstore.Create(filepath.Join(dir, "diffs", "root.diff"), opts)
			if err != nil {
				t.Fatal(err)
			}
			defer disk.Close()
			generation := uint64(1)
			if !scenario.missing || scenario.memory {
				if err = disk.Checkpoint(ctx, m.RetirementCheckpointID); err != nil {
					t.Fatal(err)
				}
				view, err := disk.Export(ctx, m.RetirementCheckpointID)
				if err != nil {
					t.Fatal(err)
				}
				generation = view.FrozenGeneration()
				view.Close()
			}
			if scenario.stale {
				generation++
			}
			info := disk.Info()
			disk.Close()
			id, _ := resource.NewClientID()
			producer := exec.Command("sleep", "60")
			if err = producer.Start(); err != nil {
				t.Fatal(err)
			}
			process, identifyErr := resource.IdentifyProcess(producer.Process.Pid)
			producer.Process.Kill()
			producer.Wait()
			if identifyErr != nil {
				t.Fatal(identifyErr)
			}
			g := checkpoint.Manifest{Version: 1, ID: id, CheckpointID: m.RetirementCheckpointID, Generation: sandboxfile.NewFrozenGeneration(), SandboxRef: checkpointSandboxRef, DirectoryIdentity: "directory", Producer: process,
				Capture: memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: m.TaskID, InstanceID: m.RetirementInstanceID, RunID: m.RunID}, OperationID: m.RetirementOperationID},
				Disks:   []checkpoint.Disk{{ID: checkpoint.DiskID(id, "root"), Name: "root", Role: "overlay", Generation: generation, Info: info, Data: checkpoint.FileIdentity{Inode: 1}}}}

			var memoryID string
			if scenario.memory {
				memoryID = "memory-" + id
				frozen := memorycheckpoint.FrozenObject{Descriptor: memorycheckpoint.Descriptor{Version: 1, MemoryID: memoryID, CheckpointID: g.CheckpointID, Size: 4096, MapRef: checkpointSnapshotRef}, Producer: process, Device: 1, Inode: 1, SnapshotRef: checkpointSnapshotRef, SandboxRef: g.SandboxRef, Captured: true, Capture: g.Capture, Versioned: true}
				description, marshalErr := json.Marshal(frozen)
				if marshalErr != nil {
					t.Fatal(marshalErr)
				}
				g.SnapshotRef = checkpointSnapshotRef
				g.Memory = &holder.Record{Version: holder.Version, ID: memoryID, Owner: id, Origin: holder.Origin{Kind: "memfd", Ref: memoryID, Descriptor: description}, Metadata: &holder.Metadata{Role: "memory", Entry: "memory", Size: 4096, PayloadSize: 4096}}
			}
			if err = checkpoint.Commit(dir, g); err != nil {
				t.Fatal(err)
			}
			if err = g.EnsureMembers(dir); err != nil {
				t.Fatal(err)
			}
			records, _ := holder.NewStore(dir)
			if scenario.memory {
				output := holder.VersionOutput{Path: filepath.Join("memory", "diffs", memoryID+".diff"), DiffID: memoryID, CheckpointID: g.CheckpointID}
				if err = records.ReserveVersion(memoryID, id, output); err != nil {
					t.Fatal(err)
				}
				name := filepath.Join(dir, output.Path)
				if err = os.MkdirAll(filepath.Dir(name), 0700); err != nil {
					t.Fatal(err)
				}
				base := fmt.Sprintf("memory/v1/%x", sha256.Sum256([]byte("{\"refs\":[]}")))
				memoryOpts := diffstore.Options{DiffID: memoryID, BaseID: base, LogicalSize: 4096, Key: opts.Key}
				if scenario.wrongKey {
					wrong := [32]byte{1, 2, 3}
					memoryOpts.Key = &wrong
				}
				backend, openErr := diffstore.Create(name, memoryOpts)
				if openErr != nil {
					t.Fatal(openErr)
				}
				if !scenario.missing {
					err = backend.Checkpoint(ctx, g.CheckpointID)
				}
				err = errors.Join(err, backend.Close())
				if err != nil {
					t.Fatal(err)
				}
			}

			if err = records.Update(id, id, func(r *holder.Record) error { r.ExecutionRetired = true; return nil }); err != nil {
				t.Fatal(err)
			}
			if scenario.encrypted {
				f.o.cfg.ManifestConfig = filepath.Join(t.TempDir(), "manifest.yaml")
				if err = os.WriteFile(f.o.cfg.ManifestConfig, []byte("crypto:\n  local: required\n"), 0600); err != nil {
					t.Fatal(err)
				}
				exe, err := os.Executable()
				if err != nil {
					t.Fatal(err)
				}
				tool := filepath.Join(t.TempDir(), "node-ctl")
				body := fmt.Sprintf("#!/bin/sh\nset -eu\n[ \"$1\" = checkpoint-capture ]\nexport ORCH_CAPTURE_HELPER=1\nexec %q -test.run=^TestConfiguredCaptureHelper$\n", exe)
				if err = os.WriteFile(tool, []byte(body), 0700); err != nil {
					t.Fatal(err)
				}
				f.o.executables = configresolve.ExecutablesForNodeCtl(tool)
			}
			if changed, err := f.o.st.SetPausing(ctx, f.sb.ID, f.sb.RunID, true); err != nil || !changed {
				t.Fatalf("prepare: %v %v", changed, err)
			}
			// Recovery itself must invoke the configured owner. No manual repair or consumer open.
			err = f.o.reconcileRetiredRun(ctx, m)
			current, getErr := f.o.st.Get(ctx, f.sb.ID)
			if getErr != nil {
				t.Fatal(getErr)
			}
			if scenario.stale || scenario.wrongKey {
				if err == nil || current.State != types.StatePausing {
					t.Fatalf("unverified capture escaped pending: state=%s err=%v", current.State, err)
				}
				memberID := g.Disks[0].ID
				if scenario.memory {
					memberID = memoryID
				}
				member, e := records.Read(memberID)
				if e != nil || member.Complete {
					t.Fatalf("invalid completion persisted: %v", e)
				}
				return
			}
			want := types.StatePaused
			if scenario.missing {
				want = types.StateDead
			}
			if current.State != want {
				t.Fatalf("recovery: state=%s want=%s err=%v", current.State, want, err)
			}
			if !scenario.missing {
				wantSource := types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: checkpointSandboxRef}
				if scenario.memory {
					wantSource = types.ResumeSource{Kind: types.ResumeSourceSnapshot, Ref: checkpointSnapshotRef, SandboxRef: checkpointSandboxRef}
				}
				if (err != nil && !errors.Is(err, errRetirementPending)) || current.ResumeSource != wantSource {
					t.Fatalf("recovered source: state=%s err=%v", current.State, err)
				}
				memberID := g.Disks[0].ID
				if scenario.memory {
					memberID = memoryID
				}
				member, e := records.Read(memberID)
				if e != nil || !member.Complete {
					t.Fatalf("completion not repaired: %v", e)
				}
				saved, _, e := f.o.st.RunPoolOwnership(ctx, m.RunID)
				if e != nil || (saved.RunID != "" && (!saved.ValidCaptureHolder() || saved.GroupID != id || saved.MemoryID != memoryID)) {
					t.Fatalf("ownership not repaired: %v", e)
				}
			}
		})
	}
}

func TestConcurrentManagedRecoveryNeverCommitsUnreadableCapture(t *testing.T) {
	for _, saved := range []bool{false, true} {
		t.Run(fmt.Sprint(saved), func(t *testing.T) {
			ctx := context.Background()
			f := pendingPauseFixture(t)
			stopRetirementWorkers(t, f.o)
			m := retiredTestOwnership(t, f)
			m.Role, m.MemoryID, m.MemoryEpoch, m.GroupID = "", "", 0, ""
			if err := f.o.saveRunOwnership(ctx, m); err != nil {
				t.Fatal(err)
			}
			dir := filepath.Join(m.RetirementBaseDir, "checkpoint")
			if err := os.MkdirAll(filepath.Join(dir, "diffs"), 0700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, "diffs", "root.diff")
			disk, err := diffstore.Create(path, diffstore.Options{DiffID: "root", BaseID: "base", LogicalSize: 4096})
			if err != nil {
				t.Fatal(err)
			}
			generation := uint64(1)
			if saved {
				if err = disk.Checkpoint(ctx, m.RetirementCheckpointID); err != nil {
					t.Fatal(err)
				}
				v, err := disk.Export(ctx, m.RetirementCheckpointID)
				if err != nil {
					t.Fatal(err)
				}
				generation = v.FrozenGeneration()
				v.Close()
			}
			info := disk.Info()
			disk.Close()
			id, _ := resource.NewClientID()
			process, _ := resource.IdentifyProcess(os.Getpid())
			g := checkpoint.Manifest{Version: 1, ID: id, CheckpointID: m.RetirementCheckpointID, Generation: sandboxfile.NewFrozenGeneration(), SandboxRef: checkpointSandboxRef, DirectoryIdentity: "directory", Producer: process,
				Capture: memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: m.TaskID, InstanceID: m.RetirementInstanceID, RunID: m.RunID}, OperationID: m.RetirementOperationID},
				Disks:   []checkpoint.Disk{{ID: checkpoint.DiskID(id, "root"), Name: "root", Role: "overlay", Generation: generation, Info: info, Data: checkpoint.FileIdentity{Inode: 1}}}}
			if err = checkpoint.Commit(dir, g); err != nil {
				t.Fatal(err)
			}
			if err = g.EnsureMembers(dir); err != nil {
				t.Fatal(err)
			}
			records, _ := holder.NewStore(dir)
			if err = records.Update(id, id, func(r *holder.Record) error { r.ExecutionRetired = true; return nil }); err != nil {
				t.Fatal(err)
			}
			if changed, err := f.o.st.SetPausing(ctx, f.sb.ID, f.sb.RunID, true); err != nil || !changed {
				t.Fatalf("prepare: %v %v", changed, err)
			}
			pausing, err := f.o.st.Get(ctx, f.sb.ID)
			if err != nil {
				t.Fatal(err)
			}
			// Hold the real DIFF metadata byte while the run-end worker owns recovery.
			lock, err := os.OpenFile(path+".lock", os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			if err = unix.FcntlFlock(lock.Fd(), unix.F_OFD_SETLK, &unix.Flock_t{Type: unix.F_WRLCK, Start: 1, Len: 1}); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- f.o.reconcileRetiredRun(ctx, m) }()
			joined := false
			defer func() {
				lock.Close()
				if !joined {
					select {
					case <-done:
					case <-time.After(5 * time.Second):
						t.Error("recovery did not leave metadata wait")
					}
				}
			}()
			deadline := time.Now().Add(5 * time.Second)
			for {
				// Observe the claim without taking it: a RecoverCompletion probe
				// can win the lock and make the run-end worker defer its attempt.
				if checkpointWriterClaimed(t, dir, g.Disks[0].ID) {
					break
				}
				select {
				case err := <-done:
					joined = true
					t.Fatalf("run-end left before the recovery barrier: %v", err)
				default:
				}
				if time.Now().After(deadline) {
					t.Fatal("run-end did not enter recovery")
				}
				time.Sleep(time.Millisecond)
			}
			permit := &ctl.HostRetirementPermit{OperationID: m.RetirementOperationID, CheckpointID: m.RetirementCheckpointID}
			if source, err := f.o.recoverCaptureOutcome(ctx, pausing, permit, types.ResumeSource{}, errors.New("lost CLI reply")); !errors.Is(err, errCaptureOutcomePending) || source.Valid() {
				t.Fatalf("contended capture was recovered as usable: %+v %v", source, err)
			}
			source := types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: checkpointSandboxRef}
			if changed, err := f.o.commitPausedCapture(ctx, pausing, source, ""); changed || !errors.Is(err, errCaptureOutcomePending) {
				t.Fatalf("unreadable capture committed paused: %v %v", changed, err)
			}
			current, err := f.o.st.Get(ctx, f.sb.ID)
			if err != nil || current.State != types.StatePausing {
				t.Fatalf("pending state lost: %+v %v", current, err)
			}
			lock.Close()
			select {
			case err = <-done:
				joined = true
			case <-time.After(5 * time.Second):
				t.Fatal("recovery did not finish")
			}
			if err != nil && !retirementIsPending(err) {
				t.Fatalf("run-end recovery: %v", err)
			}
			capture, err := f.o.readRunCapture(ctx, m)
			if err != nil || capture == nil || capture.FileReady != saved || capture.Lost() == saved {
				t.Fatalf("post-contention outcome: %+v %v", capture, err)
			}
			current, err = f.o.st.Get(ctx, f.sb.ID)
			if err != nil || saved && current.State != types.StatePaused || !saved && current.State == types.StatePaused {
				t.Fatalf("wrong final state: %+v %v", current, err)
			}
		})
	}
}

// checkpointWriterClaimed reads the kernel lock table without competing with
// recovery. The metadata lock held by the caller keeps this claim stable.
func checkpointWriterClaimed(t *testing.T, directory, id string) bool {
	t.Helper()
	name := filepath.Join(directory, ".holder", fmt.Sprintf("%x.writer", sha256.Sum256([]byte(id))))
	var st unix.Stat_t
	if err := unix.Stat(name, &st); errors.Is(err, os.ErrNotExist) {
		return false
	} else if err != nil {
		t.Fatal(err)
	}
	locks, err := os.ReadFile("/proc/locks")
	if err != nil {
		t.Fatal(err)
	}
	fileID := fmt.Sprintf("%02x:%02x:%d", unix.Major(uint64(st.Dev)), unix.Minor(uint64(st.Dev)), st.Ino)
	for _, line := range strings.Split(string(locks), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 8 && fields[1] == "FLOCK" && fields[3] == "WRITE" && fields[4] == fmt.Sprint(os.Getpid()) && fields[5] == fileID {
			return true
		}
	}
	return false
}
