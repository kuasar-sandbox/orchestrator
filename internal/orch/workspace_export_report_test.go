package orch

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/configresolve"
	"github.com/kuasar-sandbox/orchestrator/internal/migrationtoken"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/workspacedisk"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
)

func TestWorkspaceExportTokenAndReportUseSameDisk(t *testing.T) {
	for _, mode := range []string{"local", "bundle"} {
		t.Run(mode, func(t *testing.T) { testWorkspaceExportTokenAndReport(t, mode) })
	}
}
func testWorkspaceExportTokenAndReport(t *testing.T, mode string) {
	o, sb, apiKey := runningWorkspaceFixture(t)
	o.cfg.Checkpoint.Mode = mode
	sb.State = types.StatePaused
	sb.ResumeSource = types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: "manifest://" + strings.Repeat("e", 64)}
	if err := o.st.Put(t.Context(), sb); err != nil {
		t.Fatal(err)
	}
	size := int64(8192)
	disk := rtconfig.DiskV1{Kind: "disk", Version: 1, Size: &size, Base: "manifest://" + strings.Repeat("a", 64), BaseFromRefs: []string{"manifest://" + strings.Repeat("b", 64)}}
	report := artifact.DiskReport{Refs: true, DiskRefs: []string{disk.Base, disk.BaseFromRefs[0]}, RemovedRefs: []string{"file://old.overlay@digest:" + strings.Repeat("c", 64) + "@location:archive"}}
	result := workspacedisk.Result{Disk: &disk, Report: &report}
	file := installWorkspaceResult(t, o, result)
	out, err := o.ExportWorkspace(t.Context(), sb.ID, apiKey, "project", api.WorkspaceExportOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var request workspacedisk.Request
	rawRequest, err := os.ReadFile(file + ".request")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(rawRequest, &request); err != nil {
		t.Fatal(err)
	}
	if request.Operation != "export" || request.Mode != mode {
		t.Fatalf("workspace publication request: %+v", request)
	}
	decoded, err := migrationtoken.OpenWorkspace(migrationtoken.KeyMaterial{APISecret: sb.APISecret, ManifestKey: sb.ManifestKey}, out.Result)
	if err != nil || decoded.Base != disk.Base || !slices.Equal(decoded.BaseFromRefs, disk.BaseFromRefs) || !slices.Equal(out.DiskRefs, report.DiskRefs) || !slices.Equal(out.RemovedRefs, report.RemovedRefs) || !out.Refs {
		t.Fatalf("token/report mismatch: disk=%+v report=%+v err=%v", decoded, out, err)
	}
	stored, err := o.st.Get(t.Context(), sb.ID)
	if err != nil || stored.ResumeSource != sb.ResumeSource || stored.State != types.StatePaused {
		t.Fatalf("workspace export changed source: %+v %v", stored, err)
	}

	for _, invalid := range []workspacedisk.Result{
		{Disk: &disk},
		{Disk: &disk, Report: &artifact.DiskReport{}},
		{Disk: &disk, Report: &artifact.DiskReport{Refs: true, DiskRefs: []string{disk.Base}, RemovedRefs: []string{}}},
	} {
		raw, err := json.Marshal(invalid)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, raw, 0600); err != nil {
			t.Fatal(err)
		}
		if got, err := o.ExportWorkspace(t.Context(), sb.ID, apiKey, "project", api.WorkspaceExportOptions{}); !errors.Is(err, api.ErrWorkspaceUnavailable) || got.Result != "" {
			t.Fatalf("invalid report produced token: %+v, %v", got, err)
		}
	}
}

// Long logical carrier names may recur in distinct removed selectors. The
// export helper must retain the complete delta beyond the old 1 MiB budget,
// while unrelated helper operations keep their original bound.
func TestWorkspaceExportHelperCarriesLargeReferenceDelta(t *testing.T) {
	o, sb, _ := runningWorkspaceFixture(t)
	size := int64(4096)
	disk := rtconfig.DiskV1{Kind: "disk", Version: 1, Size: &size, Base: "manifest://" + strings.Repeat("a", 64)}
	report := artifact.DiskReport{Refs: true, DiskRefs: []string{disk.Base}, RemovedRefs: []string{}}
	for i := range 18 {
		report.RemovedRefs = append(report.RemovedRefs, fmt.Sprintf("file://old.bundle@manifest:%064x@location:%s", i, strings.Repeat("a", 64<<10)))
	}
	want := workspacedisk.Result{Disk: &disk, Report: &report}
	raw, err := json.Marshal(want)
	if err != nil || len(raw) <= rtconfig.MaxPortableConfigBytes || len(raw) > workspacedisk.MaxExportResultBytes {
		t.Fatalf("invalid boundary fixture size=%d: %v", len(raw), err)
	}
	installWorkspaceResult(t, o, want)
	got, err := o.callWorkspaceStorage(t.Context(), sb.ManifestKey, workspacedisk.Request{Operation: "export"})
	if err != nil {
		t.Fatal(err)
	}
	if err := got.ValidateExport(); err != nil || !slices.Equal(got.Report.RemovedRefs, report.RemovedRefs) {
		t.Fatalf("truncated export report: %v", err)
	}
	if _, err := o.callWorkspaceStorage(t.Context(), sb.ManifestKey, workspacedisk.Request{Operation: "list"}); !errors.Is(err, api.ErrWorkspaceUnavailable) {
		t.Fatalf("unrelated helper budget changed: %v", err)
	}
}

func installWorkspaceResult(t *testing.T, o *Orchestrator, result workspacedisk.Result) string {
	t.Helper()
	dir := t.TempDir()
	file := filepath.Join(dir, "result.json")
	raw, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, raw, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KS_TEST_WORKSPACE_RESULT", file)
	nodeCtl := filepath.Join(dir, "node-ctl")
	if err := os.WriteFile(nodeCtl, []byte("#!/bin/sh\ncat > \"$KS_TEST_WORKSPACE_RESULT.request\"\ncat \"$KS_TEST_WORKSPACE_RESULT\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	o.SetExecutables(configresolve.ExecutablesForNodeCtl(nodeCtl))
	return file
}

func TestWorkspaceExportUsesRetainedPairAfterResume(t *testing.T) {
	o, sb, key := runningWorkspaceFixture(t)
	ctx := t.Context()
	sb.State = types.StatePausing
	if err := o.st.Put(ctx, sb); err != nil {
		t.Fatal(err)
	}
	saved := types.ResumeSource{Kind: types.ResumeSourceSnapshot, Ref: "manifest://" + strings.Repeat("c", 64), SandboxRef: "manifest://" + strings.Repeat("d", 64)}
	if ok, err := o.st.CommitPaused(ctx, sb.ID, sb.RunID, saved, "saved"); err != nil || !ok {
		t.Fatalf("capture: %v %v", ok, err)
	}
	sb.State = types.StateRunning
	if err := o.st.Put(ctx, sb); err != nil {
		t.Fatal(err)
	}
	size := int64(8192)
	disk := rtconfig.DiskV1{Kind: "disk", Version: 1, Size: &size, Base: "manifest://" + strings.Repeat("a", 64)}
	file := installWorkspaceResult(t, o, workspacedisk.Result{Disk: &disk, Report: &artifact.DiskReport{Refs: true, DiskRefs: []string{disk.Base}, RemovedRefs: []string{}}})
	for _, tc := range []struct {
		key, id string
		want    error
	}{{"foreign", "saved", api.ErrNotFound}, {key, "unknown", api.ErrNotFound}, {key, "saved", nil}} {
		if _, err := o.ExportWorkspace(ctx, sb.ID, tc.key, "historical", api.WorkspaceExportOptions{CheckpointID: tc.id}); !errors.Is(err, tc.want) {
			t.Fatalf("checkpoint %q: %v", tc.id, err)
		}
	}
	raw, err := os.ReadFile(file + ".request")
	if err != nil {
		t.Fatal(err)
	}
	var req workspacedisk.Request
	if err := json.Unmarshal(raw, &req); err != nil || req.Source != saved.SandboxRef || req.Name != "historical" {
		t.Fatalf("request: %s %v", raw, err)
	}
	if row, err := o.st.Checkpoint(ctx, sb.ID, "saved"); err != nil || row == nil || row.Source != saved {
		t.Fatalf("source consumed: %+v %v", row, err)
	}
}

func TestLiveReceiveDoesNotHoldDiagnosticPipe(t *testing.T) {
	o, sb, _ := runningWorkspaceFixture(t)
	nodeCtl := filepath.Join(t.TempDir(), "node-ctl")
	// The receiver may leave an independently running holder. Its stderr
	// must be the service's own descriptor, never the helper's copy pipe.
	script := "#!/bin/sh\nset -eu\ncat >/dev/null\ntest /proc/self/fd/2 -ef /proc/$PPID/fd/2\necho '{}'\n"
	if err := os.WriteFile(nodeCtl, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	o.SetExecutables(configresolve.ExecutablesForNodeCtl(nodeCtl))
	if _, err := o.callWorkspaceStorage(t.Context(), sb.ManifestKey, workspacedisk.Request{Operation: "live-receive"}); err != nil {
		t.Fatal(err)
	}
}

// An interrupted first Create can leave only the user's selection in the
// plan after Reset. The recovered E still owns the inherited disk.
func TestPausedExportUsesRecoveredTable(t *testing.T) {
	o, sb, key := runningWorkspaceFixture(t)
	sb.State = types.StatePaused
	sb.WorkspacePlan[0].Name = "reserved"
	sb.ResumeSource = types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: "manifest://" + strings.Repeat("e", 64)}
	if err := o.st.Put(t.Context(), sb); err != nil {
		t.Fatal(err)
	}
	size := int64(8192)
	disk := rtconfig.DiskV1{Kind: "disk", Version: 1, Size: &size, Base: "manifest://" + strings.Repeat("a", 64)}
	file := installWorkspaceResult(t, o, workspacedisk.Result{Disk: &disk, Report: &artifact.DiskReport{Refs: true, DiskRefs: []string{disk.Base}, RemovedRefs: []string{}}})
	if _, err := o.ExportWorkspace(t.Context(), sb.ID, key, "work", api.WorkspaceExportOptions{}); err != nil {
		t.Fatal("inherited disk", err)
	}
	var req workspacedisk.Request
	if raw, err := os.ReadFile(file + ".request"); err != nil || json.Unmarshal(raw, &req) != nil || req.Name != "work" || req.Source != sb.ResumeSource.Ref {
		t.Fatal("did not select inherited disk from E", err)
	}
	installWorkspaceResult(t, o, workspacedisk.Result{Error: "not_found"})
	if _, err := o.ExportWorkspace(t.Context(), sb.ID, key, "missing", api.WorkspaceExportOptions{}); !errors.Is(err, api.ErrNotFound) {
		t.Fatal("unknown disk", err)
	}
}
