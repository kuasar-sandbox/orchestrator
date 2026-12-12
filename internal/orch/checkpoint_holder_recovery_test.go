package orch

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type holderProcessSpec struct{ Directory, ID, Owner, ParentDirectory string }
type holderTestStream struct{ sparse.Source }

func (*holderTestStream) Close() error { return nil }
func holderFixtureStream(data []byte) (fetch.Stream, error) {
	source, err := sparse.NewSource(bytes.NewReader(data), uint64(len(data)), nil)
	return &holderTestStream{source}, err
}

// A real process and real unified RPC service, with a deterministic source and
// save gate. Resource transactions are driven explicitly by the lifecycle test.
func TestCheckpointHolderProcessHelper(t *testing.T) {
	raw := os.Getenv("ORCH_CHECKPOINT_HOLDER_SPEC")
	if raw == "" {
		return
	}
	var spec holderProcessSpec
	if err := json.Unmarshal([]byte(raw), &spec); err != nil {
		t.Fatal(err)
	}
	if spec.ParentDirectory != "" {
		pin, err := memorycheckpoint.PinDirectory(spec.ParentDirectory)
		if err != nil {
			t.Fatal(err)
		}
		defer pin.Close()
	}
	objects, err := holder.NewStore(spec.Directory)
	if err != nil {
		t.Fatal(err)
	}
	record, err := objects.Read(spec.ID)
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte{0x6d}, 4096)
	gate := make(chan struct{})
	var release sync.Once
	local := func(_ context.Context, r holder.Record) (fetch.Stream, error) {
		b, err := os.ReadFile(filepath.Join(spec.Directory, r.LocalRef))
		if err != nil {
			return nil, err
		}
		return holderFixtureStream(b)
	}
	task := holder.Task{Record: record, Local: local, Cleanup: objects.CleanupOwned,
		Prepare: func(context.Context) (fetch.Stream, holder.Metadata, error) {
			s, err := holderFixtureStream(data)
			return s, *record.Metadata, err
		},
		Save: func(ctx context.Context, _ sparse.Source, r holder.Record) (holder.Completion, fetch.Stream, error) {
			select {
			case <-gate:
			case <-ctx.Done():
				return holder.Completion{}, nil, ctx.Err()
			}
			workspace, err := objects.Workspace(r.ID, r.Owner)
			if err != nil {
				return holder.Completion{}, nil, err
			}
			path := filepath.Join(workspace, "payload")
			if err := os.WriteFile(path, data, 0600); err != nil {
				return holder.Completion{}, nil, err
			}
			ref, err := filepath.Rel(spec.Directory, path)
			if err != nil {
				return holder.Completion{}, nil, err
			}
			s, err := holderFixtureStream(data)
			return holder.Completion{Ref: ref}, s, err
		}}
	runtime, err := holder.NewRuntime(objects, spec.Owner, []holder.Task{task}, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.PrepareListener(); err != nil {
		t.Fatal(err)
	}
	if err := runtime.PublishProvider(); err != nil {
		t.Fatal(err)
	}
	go func() {
		input := bufio.NewScanner(os.Stdin)
		for input.Scan() {
			if input.Text() == "save" {
				release.Do(func() { close(gate) })
			}
		}
	}()
	fmt.Fprintln(os.Stdout, "ready")
	if err := runtime.Run(); err != nil {
		t.Fatal(err)
	}
}

type checkpointHolderProcess struct {
	cmd      *exec.Cmd
	in       io.WriteCloser
	lines    chan string
	spec     holderProcessSpec
	accounts retirementAccounts
	waitOnce sync.Once
	waitErr  error
}

func startCheckpointHolder(t *testing.T, f sandboxFinalizerFixture, m store.RunPoolOwnership, retired bool) *checkpointHolderProcess {
	t.Helper()
	return startCheckpointHolderWithParent(t, f, m, retired, "")
}

func startCheckpointHolderWithParent(t *testing.T, f sandboxFinalizerFixture, m store.RunPoolOwnership, retired bool, parentDirectory string) *checkpointHolderProcess {
	t.Helper()
	a := newRetirementAccounts(t, f, m)
	if retired {
		a.split(t, m)
	}
	spec := holderProcessSpec{Directory: filepath.Join(m.RetirementBaseDir, "checkpoint"), ID: m.MemoryID, Owner: a.child.ClientID, ParentDirectory: parentDirectory}
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestCheckpointHolderProcessHelper$", "-test.timeout=90s")
	cmd.Env = append(os.Environ(), "ORCH_CHECKPOINT_HOLDER_SPEC="+string(raw), "GORACE=atexit_sleep_ms=0")
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &checkpointHolderProcess{cmd: cmd, in: in, lines: make(chan string, 8), spec: spec, accounts: a}
	go func() {
		scanner := bufio.NewScanner(out)
		for scanner.Scan() {
			p.lines <- scanner.Text()
		}
		close(p.lines)
	}()
	t.Cleanup(func() {
		in.Close()
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
		}
		p.wait()
	})
	p.expect(t, "ready")
	return p
}
func (p *checkpointHolderProcess) wait() error {
	p.waitOnce.Do(func() { p.waitErr = p.cmd.Wait() })
	return p.waitErr
}
func (p *checkpointHolderProcess) expect(t *testing.T, want string) {
	t.Helper()
	select {
	case line := <-p.lines:
		if line != want {
			t.Fatalf("holder: %q, want %q", line, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("holder startup timed out")
	}
}
func (p *checkpointHolderProcess) kill(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	p.wait()
}
func (p *checkpointHolderProcess) record(t *testing.T) memorycheckpoint.CaptureRecord {
	t.Helper()
	r, err := p.accounts.objects.Read(p.spec.ID)
	if err != nil {
		t.Fatal(err)
	}
	c, err := memorycheckpoint.ProjectObject(r)
	if err != nil {
		t.Fatal(err)
	}
	return *c
}
func (p *checkpointHolderProcess) open(t *testing.T) *holder.Source {
	t.Helper()
	s, err := holder.Open(context.Background(), p.accounts.objects, p.spec.ID, func(_ context.Context, r holder.Record) (fetch.Stream, error) {
		b, err := os.ReadFile(filepath.Join(p.spec.Directory, r.LocalRef))
		if err != nil {
			return nil, err
		}
		return holderFixtureStream(b)
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}
func assertHolderBytes(t *testing.T, s *holder.Source) {
	t.Helper()
	b := make([]byte, 4096)
	if n, err := s.ReadAt(context.Background(), b, 0); err != nil || n != len(b) || !bytes.Equal(b, bytes.Repeat([]byte{0x6d}, 4096)) {
		t.Fatalf("holder read %d %v", n, err)
	}
}

func TestCheckpointHolderRemainsReadableAfterFullRunDirCleanup(t *testing.T) {
	f := pendingPauseFixture(t)
	stopRetirementWorkers(t, f.o)
	m := retiredTestOwnership(t, f)
	m.ParentRetired = true
	if err := f.o.saveRunOwnership(context.Background(), m); err != nil {
		t.Fatal(err)
	}
	p := startCheckpointHolder(t, f, m, true)
	f.sb.State = types.StatePaused
	f.sb.ResumeSource = types.ResumeSource{Kind: types.ResumeSourceSnapshot, Ref: checkpointSnapshotRef, SandboxRef: checkpointSandboxRef}
	if err := f.o.st.Put(context.Background(), f.sb); err != nil {
		t.Fatal(err)
	}
	checkpointCleanupTool(t, f.o, fmt.Sprintf("exit %d\n", CheckpointMemoryReadersBusyExitCode))
	if err := f.o.finalizePausedCleanupOnce(f.sb.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(f.sb.RunDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("RunDir survives: %v", err)
	}
	r := p.record(t)
	if !r.RuntimeRetired || r.FileReady || r.RAMReleased || r.Version != memorycheckpoint.ObjectCaptureVersion {
		t.Fatalf("unexpected projection: %+v", r)
	}
	assertHolderBytes(t, p.open(t))
}
func TestFailedSuccessorCleanupLeavesIndependentHolderReadable(t *testing.T) {
	f := pendingPauseFixture(t)
	stopRetirementWorkers(t, f.o)
	m := retiredTestOwnership(t, f)
	p := startCheckpointHolder(t, f, m, true)
	successor := cloneSandbox(f.sb)
	successor.RunID = "failed-successor"
	progress := &launchCleanupProgress{runID: successor.RunID, runDir: successor.RunDir}
	if err := progress.step(context.Background(), f.o, successor, true); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(successor.RunDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed successor RunDir survives: %v", err)
	}
	assertHolderBytes(t, p.open(t))
	if p.record(t).FileReady {
		t.Fatal("cleanup waited for save")
	}
	if _, found, err := f.o.st.RunPoolOwnership(context.Background(), m.RunID); err != nil || !found {
		t.Fatalf("old R responsibility lost: %v", err)
	}
}
func TestIndependentRuntimeReleaseDoesNotWaitForHolder(t *testing.T) {
	f := pendingPauseFixture(t)
	stopRetirementWorkers(t, f.o)
	m := retiredTestOwnership(t, f)
	p := startCheckpointHolder(t, f, m, true)
	source := p.open(t)
	if _, err := p.accounts.state.EndClient(p.accounts.runtime.ClientID); err != nil {
		t.Fatal(err)
	}
	r := p.record(t)
	if err := f.o.releaseRetiredRun(context.Background(), m, &r); err != nil {
		t.Fatal(err)
	}
	if _, found, err := f.o.st.RunPoolOwnership(context.Background(), m.RunID); err != nil || found {
		t.Fatalf("finished R retained: %v", err)
	}
	h, ok := p.accounts.state.ClientSnapshot(p.accounts.child.ClientID)
	if !ok || h.ReservationMemory != 256<<20 || h.SourceClientID != "" {
		t.Fatalf("H quota changed: %+v", h)
	}
	assertHolderBytes(t, source)
	if p.record(t).FileReady {
		t.Fatal("R waited for H localization")
	}
}
func TestKilledHolderHasNoConsumerFDAndRetainsQuotaUntilSourceEnds(t *testing.T) {
	f := pendingPauseFixture(t)
	stopRetirementWorkers(t, f.o)
	m := retiredTestOwnership(t, f)
	p := startCheckpointHolder(t, f, m, true)
	source := p.open(t)
	assertHolderBytes(t, source)
	p.kill(t)
	b := make([]byte, 1)
	if _, err := source.ReadAt(context.Background(), b, 0); err == nil {
		t.Fatal("consumer retained source RAM after holder death")
	}
	if !p.record(t).Lost() {
		t.Fatal("lost source not reported")
	}
	a, err := p.accounts.state.EndClient(p.accounts.child.ClientID)
	if err != nil || a.Phase != resource.PhaseEnded || a.Memory != 256<<20 {
		t.Fatalf("premature H settlement: %+v %v", a, err)
	}
	if _, err := p.accounts.state.EndClient(p.accounts.runtime.ClientID); err != nil {
		t.Fatal(err)
	}
	a, ok, err := p.accounts.state.ClientAccount(f.sb.ID, p.accounts.child.ClientID)
	if err != nil || !ok || a.Phase != resource.PhaseReleased || a.Memory != 0 {
		t.Fatalf("settlement: %+v %v", a, err)
	}
}
