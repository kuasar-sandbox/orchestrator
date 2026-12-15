package orch

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"github.com/kuasar-sandbox/orchestrator/internal/livewire"
	"github.com/kuasar-sandbox/orchestrator/internal/migrationtoken"
	"github.com/kuasar-sandbox/orchestrator/internal/strictjson"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/workspacedisk"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/restore"
)

func (o *Orchestrator) selectLiveTemplate(ctx context.Context, sb *types.Sandbox, t types.TemplateID) error {
	route, runtime, err := livesource.ParseLocator(t.Ref, t.Kind == types.KindSnp)
	if err != nil {
		return api.ErrBadRequest
	}
	if route.Expired(time.Now().UnixMilli()) {
		return api.ErrWorkspaceConflict
	}
	if !runtime.IsZero() {
		path, err := filepath.Abs(o.runtimeFileFor(sb.Profile))
		if err != nil {
			return err
		}
		ref := manifest.Ref{Scheme: manifest.RefSchemeFile, Path: runtime.Basename, DigestScheme: "digest", Digest: runtime.Digest}
		if _, err = restore.ResolveRuntimeBinding(ctx, "file://"+path, ref.String()); err != nil {
			return migrationtoken.ErrIncompatible
		}
	}
	sb.Import = &types.ImportState{Template: true, Root: &livesource.Source{Route: route}}
	return nil
}

type liveInput struct {
	name, alias, dir, view string
	source                 livesource.Source
	disk                   *types.LiveDiskBinding
}

func (in liveInput) refs() []string {
	refs := in.source.Refs
	if in.view == "sandbox" {
		refs = in.source.SandboxRefs()
	}
	if in.alias == "" {
		return refs
	}
	out := make([]string, len(refs))
	for i, raw := range refs {
		r, _ := manifest.ParseRef(raw)
		r.Source = in.alias
		out[i] = r.String()
	}
	return out
}

func liveInputs(sb *types.Sandbox) []liveInput {
	dir := filepath.Join(sb.BaseDir, "checkpoint")
	var out []liveInput
	m := sb.Import
	if m == nil {
		return nil
	}
	if m.Root != nil {
		kind := "whole"
		if m.Cold && m.Original.Kind == types.ResumeSourceSnapshot {
			kind = "sandbox"
		}
		out = append(out, liveInput{source: *m.Root, dir: dir, view: kind})
	}
	for i := range m.Disks {
		d := &m.Disks[i]
		owned := dir
		if d.Attempt != "" {
			owned = filepath.Join(dir, ".live", "binds", d.Attempt)
		}
		out = append(out, liveInput{name: d.Name, alias: d.Alias, source: d.Source, dir: owned, view: "workspace", disk: d})
	}
	return out
}

func (o *Orchestrator) liveStatus(ctx context.Context, sb *types.Sandbox, in liveInput) (artifact.LiveReadiness, error) {
	if len(in.source.Refs) == 0 {
		return artifact.LiveReadiness{NeedsSource: true}, nil
	}
	result, err := o.callWorkspaceStorage(ctx, sb.ManifestKey, workspacedisk.Request{Operation: "live-status", SandboxID: sb.ID, SourceDir: in.dir, ManifestConfig: o.cfg.ManifestConfig, LiveRefs: in.refs()})
	if err != nil {
		return artifact.LiveReadiness{}, err
	}
	if result.LiveStatus == nil {
		return artifact.LiveReadiness{}, api.ErrWorkspaceUnavailable
	}
	return *result.LiveStatus, nil
}

// LiveLocalized is deliberately a local query. Re-reading the version at the
// end prevents a completed old dependency set from confirming a newer one.
func (o *Orchestrator) LiveLocalized(ctx context.Context, sb *types.Sandbox) bool {
	if !sb.Import.HasLive() {
		return false
	}
	for _, in := range liveInputs(sb) {
		if in.disk != nil && in.disk.Pending {
			return false
		}
		status, err := o.liveStatus(ctx, sb, in)
		if err != nil || !status.Localized {
			return false
		}
	}
	latest, err := o.st.Get(ctx, sb.ID)
	return err == nil && latest != nil && latest.Import != nil && latest.InstanceID == sb.InstanceID && latest.Import.Revision == sb.Import.Revision
}

func (o *Orchestrator) dialLive(ctx context.Context, sb *types.Sandbox, in liveInput) (*net.TCPConn, []byte, error) {
	if in.source.Expired(time.Now().UnixMilli()) {
		return nil, nil, api.ErrWorkspaceConflict
	}
	cfg := o.cfg.Checkpoint.LiveListen
	cfg.Defaults()
	timeout, err := time.ParseDuration(cfg.HandshakeTimeout)
	if err != nil {
		return nil, nil, err
	}
	op, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req := livewire.Request{Authority: in.source.Address, ExportID: in.source.ExportID, View: in.view, Disk: in.source.DiskName}
	conn, raw, err := livewire.Dial(op, req, sb.APISecret)
	switch {
	case errors.Is(err, livewire.ErrClosed):
		return nil, nil, api.ErrWorkspaceConflict
	case errors.Is(err, livewire.ErrBusy):
		return nil, nil, errors.Join(api.ErrWorkspaceUnavailable, livewire.ErrBusy)
	case errors.Is(err, livewire.ErrDenied):
		return nil, nil, api.ErrNotAllowed
	case err != nil:
		return nil, nil, api.ErrWorkspaceUnavailable
	}
	return conn, raw, nil
}

func checkLiveDisk(raw []byte, d *types.LiveDiskBinding) error {
	var view struct {
		Disk   artifact.DiskV1 `json:"disk"`
		Report json.RawMessage `json:"report"`
	}
	if strictjson.Decode(raw, &view) != nil || view.Disk.Identity() != d.Disk.Identity() {
		return livesource.ErrInvalid
	}
	r, err := artifact.DecodeLiveDiskReport(view.Report)
	if err != nil || !r.Live || !r.Refs || !slices.Equal(r.LiveRefs, d.Source.Refs) {
		return livesource.ErrInvalid
	}
	match := workspacedisk.Result{Disk: &view.Disk, Report: &r.DiskReport}
	return match.ValidateExport()
}

func (in *liveInput) checkReport(raw []byte, sb *types.Sandbox, tmpl types.TemplateID) error {
	if in.disk != nil {
		return checkLiveDisk(raw, in.disk)
	}
	m := sb.Import
	role := artifact.RoleSandbox
	if in.view == "whole" && (m.Original.Kind == types.ResumeSourceSnapshot || m.Template && tmpl.Kind == types.KindSnp) {
		role = artifact.RoleSnapshot
	}
	report, err := artifact.DecodeLivePublishReport(raw, role)
	if err != nil || !report.Live || !report.Refs {
		return livesource.ErrInvalid
	}
	root := types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: report.SandboxRef}
	if role == artifact.RoleSnapshot {
		root = types.ResumeSource{Kind: types.ResumeSourceSnapshot, Ref: report.SnapshotRef, SandboxRef: report.SandboxRef}
	}
	if m.Template && m.Original.Empty() {
		_, runtime, err := livesource.ParseLocator(tmpl.Ref, tmpl.Kind == types.KindSnp)
		ref, e := livesource.Object(root.Ref)
		if err != nil || e != nil || ref.Runtime != runtime {
			return livesource.ErrInvalid
		}
		in.source.Refs = report.LiveRefs
		if err = in.source.Validate(); err != nil {
			return err
		}
		// Only the root worker writes these fields. They are committed together
		// after all workers have joined.
		m.Original = root
		m.Root = &in.source
		return nil
	}
	expected := m.Original
	if in.view == "sandbox" {
		expected = types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: expected.SandboxRef}
	}
	if root != expected || !slices.Equal(report.LiveRefs, in.refs()) {
		return livesource.ErrInvalid
	}
	return nil
}

func (o *Orchestrator) receiveOne(ctx context.Context, sb *types.Sandbox, tmpl types.TemplateID, in liveInput) error {
	status, err := o.liveStatus(ctx, sb, in)
	if err != nil {
		return err
	}
	if !status.NeedsSource {
		return nil
	}
	conn, raw, err := o.dialLive(ctx, sb, in)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err = in.checkReport(raw, sb, tmpl); err != nil {
		return err
	}
	file, err := conn.File()
	if err != nil {
		return err
	}
	defer file.Close()
	req := workspacedisk.Request{Operation: "live-receive", Name: in.alias, SourceDir: in.dir, SandboxID: sb.ID, Mode: o.cfg.Checkpoint.Mode, LiveRefs: in.refs(), DataFD: 3, HolderExecutable: o.executables.SandboxCtl(), ManifestConfig: o.cfg.ManifestConfig}
	_, err = o.callWorkspaceStorage(ctx, sb.ManifestKey, req, file)
	return err
}

func (o *Orchestrator) receiveLive(ctx context.Context, sb *types.Sandbox, tmpl types.TemplateID) error {
	if err := os.MkdirAll(filepath.Join(sb.BaseDir, "checkpoint"), 0700); err != nil {
		return err
	}
	inputs := liveInputs(sb)
	failures := make([]error, len(inputs))
	var workers sync.WaitGroup
	for _, in := range inputs {
		if in.disk != nil && in.disk.Pending {
			return api.ErrWorkspaceConflict
		}
	}
	for i, in := range inputs {
		workers.Go(func() { failures[i] = o.receiveOne(ctx, sb, tmpl, in) })
	}
	workers.Wait()
	if err := errors.Join(failures...); err != nil {
		return err
	}
	if sb.Import.Template && !sb.Import.EverRan {
		return o.st.SaveImport(ctx, sb)
	}
	return nil
}

// A refused connection has no guest or committed disk binding to recover.
// Once admitted, invalid content and first-run failures are terminal for this
// exact run. Leave ordinary resume, cancellation and scheduling retries alone.
func failedFirstLiveImport(sb *types.Sandbox, err error) bool {
	if !sb.Import.FirstLiveImport() || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	switch launchFailureStage(err) {
	case "live_source":
		return !errors.Is(err, livewire.ErrBusy)
	case "artifact_prepare", "runtime":
		return true
	}
	return false
}
