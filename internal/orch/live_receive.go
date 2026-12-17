package orch

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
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
			if errors.Is(err, restore.ErrRuntimeIncompatible) {
				return migrationtoken.ErrIncompatible
			}
			return err
		}
	}
	sb.Import = &types.ImportState{Template: true, Root: &livesource.Source{Route: route}}
	return nil
}

type liveInput struct {
	name, alias, dir, view string
	source                 livesource.Source
	required               []string // Subset to open, never a replacement for the authenticated report.
	disk                   *types.LiveDiskBinding
}

func (in liveInput) publicRefs() []string {
	if in.view == "sandbox" {
		return in.source.SandboxRefs()
	}
	return in.source.Refs
}

func (in liveInput) refs() []string { return in.localRefs(in.publicRefs()) }

func (in liveInput) localRefs(refs []string) []string {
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

func (in liveInput) requiredRefs() []string {
	if in.required != nil {
		return in.required
	}
	return in.refs()
}

// Select only authenticated members. An unknown dependency cannot be
// silently treated as local, even if all other receivers are complete.
func (in *liveInput) selectRefs(required []string) error {
	inventory := in.refs()
	for _, raw := range required {
		if _, ok := slices.BinarySearch(inventory, raw); !ok {
			return livesource.ErrInvalid
		}
	}
	in.required = required
	return nil
}

func liveInputs(sb *types.Sandbox) []liveInput {
	dir := filepath.Join(sb.BaseDir, "checkpoint")
	var out []liveInput
	m := sb.Import
	if m == nil {
		return nil
	}
	if m.Root != nil {
		root := liveInput{source: *m.Root, dir: dir, view: "whole"}
		if sb.LiveSandboxOnly() {
			root.view, root.alias = "sandbox", types.LiveColdAlias
		}
		out = append(out, root)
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

func checkpointFile(raw string) string {
	if filepath.IsAbs(raw) {
		return (manifest.Ref{Scheme: manifest.RefSchemeFile, Path: raw}).String()
	}
	return raw
}

// Once a successor has replaced the imported pair, the holder can reclaim S,
// E and superseded layers independently. Only consult the local descriptors.
// Disks attached independently remain separate roots, including hot binds
// newer than the last capture.
func (o *Orchestrator) currentLiveInputs(ctx context.Context, sb *types.Sandbox) ([]liveInput, error) {
	inputs := liveInputs(sb)
	m := sb.Import
	if m == nil || m.Root == nil || !m.EverRan || sb.ResumeSource.Empty() || strings.HasPrefix(sb.ResumeSource.Ref, "live://") {
		return inputs, nil
	}
	if types.IsPortableRef(sb.ResumeSource.Ref) {
		return inputs[1:], nil
	}
	dir, err := o.ownedLocalArtifactDir(sb, sb.ResumeSource)
	if err != nil {
		return nil, err
	}
	req := workspacedisk.Request{Operation: "live-dependencies", SourceDir: dir, Source: checkpointFile(sb.ResumeSource.Ref), ManifestConfig: o.cfg.ManifestConfig}
	if sb.ResumeSource.Kind == types.ResumeSourceSnapshot {
		req.Source, req.Snapshot = checkpointFile(sb.ResumeSource.SandboxRef), req.Source
	}
	result, err := o.callWorkspaceStorage(ctx, sb.ManifestKey, req)
	if err != nil {
		return nil, err
	}
	if len(result.LiveRefs) == 0 {
		return inputs[1:], nil
	}
	if err = inputs[0].selectRefs(inputs[0].localRefs(result.LiveRefs)); err != nil {
		return nil, err
	}
	return inputs, nil
}

func (o *Orchestrator) liveStatus(ctx context.Context, sb *types.Sandbox, in liveInput) (artifact.LiveReadiness, error) {
	if len(in.source.Refs) == 0 {
		return artifact.LiveReadiness{NeedsSource: true}, nil
	}
	result, err := o.callWorkspaceStorage(ctx, sb.ManifestKey, workspacedisk.Request{Operation: "live-status", SandboxID: sb.ID, SourceDir: in.dir, ManifestConfig: o.cfg.ManifestConfig, LiveRefs: in.requiredRefs()})
	if err != nil {
		return artifact.LiveReadiness{}, err
	}
	if result.LiveStatus == nil {
		return artifact.LiveReadiness{}, api.ErrWorkspaceUnavailable
	}
	return *result.LiveStatus, nil
}

// LiveLocalized promises offline reuse. Export may have filled the receiver
// before the first Connect, which still requires a valid import credential.
func (o *Orchestrator) LiveLocalized(ctx context.Context, sb *types.Sandbox) bool {
	return !sb.Import.FirstLiveImport() && o.liveStorageReady(ctx, sb)
}

// Re-read the durable root as well as the attachment revision. A new pause
// can replace the dependency set without changing any import credentials.
func (o *Orchestrator) liveStorageReady(ctx context.Context, sb *types.Sandbox) bool {
	if !sb.Import.HasLive() {
		return false
	}
	inputs, err := o.currentLiveInputs(ctx, sb)
	if err != nil {
		return false
	}
	for _, in := range inputs {
		if in.disk != nil && in.disk.Pending {
			return false
		}
		status, err := o.liveStatus(ctx, sb, in)
		if err != nil || !status.Localized {
			return false
		}
	}
	latest, err := o.st.Get(ctx, sb.ID)
	return err == nil && latest != nil && latest.Import != nil && latest.InstanceID == sb.InstanceID && latest.ResumeSource == sb.ResumeSource && latest.Import.Revision == sb.Import.Revision
}

var errLiveExpired = errors.New("Live credential expired before dial")

func (o *Orchestrator) dialLive(ctx context.Context, sb *types.Sandbox, in liveInput) (*net.TCPConn, []byte, error) {
	if in.source.Expired(time.Now().UnixMilli()) {
		return nil, nil, errors.Join(api.ErrWorkspaceConflict, errLiveExpired)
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
	case errors.Is(err, context.DeadlineExceeded):
		return nil, nil, errors.Join(api.ErrWorkspaceUnavailable, livewire.ErrUnreached, context.DeadlineExceeded)
	case errors.Is(err, context.Canceled):
		return nil, nil, context.Canceled
	case errors.Is(err, livewire.ErrUnreached):
		return nil, nil, errors.Join(api.ErrWorkspaceUnavailable, livewire.ErrUnreached)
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
	if root != expected || !slices.Equal(report.LiveRefs, in.publicRefs()) {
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
	// Stage Live inputs with the receiver's local default. The node delivery
	// policy is applied only when generating a portable artifact.
	req := workspacedisk.Request{Operation: "live-receive", Name: in.alias, SourceDir: in.dir, SandboxID: sb.ID, LiveRefs: in.requiredRefs(), DataFD: 3, HolderExecutable: o.executables.SandboxCtl(), ManifestConfig: o.cfg.ManifestConfig}
	_, err = o.callWorkspaceStorage(ctx, sb.ManifestKey, req, file)
	return err
}

func (o *Orchestrator) receiveLive(ctx context.Context, sb *types.Sandbox, tmpl types.TemplateID) error {
	if err := os.MkdirAll(filepath.Join(sb.BaseDir, "checkpoint"), 0700); err != nil {
		return err
	}
	inputs, err := o.currentLiveInputs(ctx, sb)
	if err != nil {
		return err
	}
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
	// A transient refusal of another input must never mask rejection of a
	// manifest, a credential or an invalid transfer.
	for _, err := range failures {
		if err != nil && !retryableLiveDial(err) {
			return err
		}
	}
	if err := errors.Join(failures...); err != nil {
		return err
	}
	if sb.Import.Template && !sb.Import.EverRan {
		return o.st.SaveImport(ctx, sb)
	}
	return nil
}

func retryableLiveDial(err error) bool {
	return errors.Is(err, livewire.ErrBusy) || errors.Is(err, livewire.ErrUnreached) || errors.Is(err, errLiveExpired)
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
		return !retryableLiveDial(err)
	case "artifact_prepare", "runtime":
		return true
	}
	return false
}
