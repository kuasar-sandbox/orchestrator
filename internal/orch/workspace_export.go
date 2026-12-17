package orch

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"slices"
	"strings"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/helperexec"
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"github.com/kuasar-sandbox/orchestrator/internal/migrationtoken"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/strictjson"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	"github.com/kuasar-sandbox/orchestrator/internal/workspacedisk"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
)

// Workspace operations can outlive a client disconnect while a child or owner
// finishes I/O. Keep the database alive and cancel their work on node shutdown.
func (o *Orchestrator) workspaceOperation(ctx context.Context) (context.Context, func(), error) {
	lifecycle := o.launchContext()
	finish, err := o.acceptedOps.Begin(lifecycle)
	if err != nil {
		return ctx, nil, api.ErrWorkspaceUnavailable
	}
	child, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(lifecycle, cancel)
	return child, func() { stop(); cancel(); finish() }, nil
}

func (o *Orchestrator) ExportWorkspace(ctx context.Context, id, apiKey, name string, options api.WorkspaceExportOptions) (types.WorkspaceExportResult, error) {
	ctx, finish, err := o.workspaceOperation(ctx)
	if err != nil {
		return types.WorkspaceExportResult{}, err
	}
	defer finish()
	// Keep both the SID lifecycle fence and applicable on-disk ownership grant
	// until publication completes. Resume, Reset, deletion and checkpoint GC
	// cannot release a selected version or change its subtree underneath us.
	guard, release, err := o.lockLifecycleMutation(ctx, id)
	if err != nil {
		return types.WorkspaceExportResult{}, err
	}
	defer release()
	sb, err := o.st.Get(guard, id)
	if err != nil {
		return types.WorkspaceExportResult{}, err
	}
	if !ownsSandbox(sb, apiKey) {
		return types.WorkspaceExportResult{}, api.ErrNotFound
	}
	if options.CheckpointID != "" {
		if sb.State == types.StateDeleting {
			return types.WorkspaceExportResult{}, api.ErrWorkspaceConflict
		}
		selected, err := o.st.Checkpoint(guard, id, options.CheckpointID)
		if err != nil {
			return types.WorkspaceExportResult{}, err
		}
		if selected == nil {
			return types.WorkspaceExportResult{}, api.ErrNotFound
		}
		// The storage helper selects the named disk from the captured E, even
		// when the current instance has resumed or replaced its workspace plan.
		sb = cloneSandbox(sb)
		sb.ResumeSource = selected.Source
	} else {
		// After an interrupted Create and Reset the saved plan may only
		// contain overrides. For a paused sandbox, select from the same
		// recovered E as ListWorkspaces, including inherited disks.
		if sb.State != types.StatePaused {
			if !workspaceDeclared(sb, name) {
				return types.WorkspaceExportResult{}, api.ErrNotFound
			}
			return types.WorkspaceExportResult{}, api.ErrWorkspaceConflict
		}
		// Only the unstarted import has authoritative local status for
		// this view. A retained version above selects its own disk table.
		if sb.Import != nil && sb.Import.Imported && !sb.Import.EverRan {
			i := slices.IndexFunc(sb.Import.Status, func(d workspace.FrozenStatus) bool { return d.Name == name })
			if i < 0 {
				return types.WorkspaceExportResult{}, api.ErrNotFound
			}
			if sb.Import.Status[i].State != "attached" {
				return types.WorkspaceExportResult{}, api.ErrWorkspaceConflict
			}
		}
	}
	if sb.Import.HasLive() && strings.HasPrefix(sb.ResumeSource.Ref, "live://") {
		if err := o.prepareLiveExportGrant(guard, sb, sb.ResumeSource); err != nil {
			return types.WorkspaceExportResult{}, err
		}
	}
	result, err := o.workspaceArchiveOperation(guard, sb, "export", name)
	if err != nil {
		return types.WorkspaceExportResult{}, err
	}
	if err := result.ValidateExport(); err != nil {
		return types.WorkspaceExportResult{}, api.ErrWorkspaceUnavailable
	}
	_, material, err := migrationKeyMaterial(guard, store.KeyPair{APISecret: sb.APISecret, ManifestKey: sb.ManifestKey, ManifestKeyFingerprint: sb.ManifestKeyFingerprint})
	if err != nil {
		return types.WorkspaceExportResult{}, err
	}
	token, err := migrationtoken.SealWorkspaceContext(guard, material, *result.Disk)
	if err != nil {
		return types.WorkspaceExportResult{}, err
	}
	return types.WorkspaceExportResult{Result: token, DiskReport: *result.Report}, nil
}

func (o *Orchestrator) workspaceArchiveOperation(ctx context.Context, sb *types.Sandbox, operation, name string) (workspacedisk.Result, error) {
	req := workspacedisk.Request{Mode: o.cfg.Checkpoint.Mode, Operation: operation, Name: name, ManifestConfig: o.cfg.ManifestConfig, RefLocationParent: o.cfg.Checkpoint.Remote.RefLocationParent, Publication: sb.StableID(), Source: sb.ResumeSource.Ref}
	if !sb.ResumeSource.Valid() {
		return workspacedisk.Result{}, api.ErrWorkspaceUnavailable
	}
	if sb.ResumeSource.Kind == types.ResumeSourceSnapshot {
		req.Source = sb.ResumeSource.SandboxRef
	}
	if !types.IsPortableRef(req.Source) {
		dir, err := o.ownedLocalArtifactDir(sb, sb.ResumeSource)
		if err != nil {
			return workspacedisk.Result{}, err
		}
		if g := sourceGrant(ctx); g == nil || g.file == nil {
			return workspacedisk.Result{}, api.ErrWorkspaceUnavailable
		}
		req.SourceDir = dir
		req.Source = checkpointFile(req.Source)
		if operation == "export" && strings.HasPrefix(req.Source, "live://") {
			if err := o.receiveWorkspace(ctx, sb, &req); err != nil {
				return workspacedisk.Result{}, err
			}
		}
	}
	if operation == "live-plan" || operation == "catalog" {
		req.SandboxID, req.CheckpointID, req.Name = sb.ID, name, ""
		if sb.ResumeSource.Kind == types.ResumeSourceSnapshot {
			req.Snapshot = sb.ResumeSource.Ref
		}
	}
	return o.callWorkspaceStorage(ctx, sb.ManifestKey, req)
}

// Use the authenticated projection only when E is missing. The holder's FD
// inventory is fixed at launch, so E and the selected layers must share one
// admission. Recheck the selection against E itself before publishing.
func (o *Orchestrator) receiveWorkspace(ctx context.Context, sb *types.Sandbox, req *workspacedisk.Request) error {
	if sb.Import == nil || sb.Import.Root == nil {
		return api.ErrWorkspaceConflict
	}
	root := liveInputs(sb)[0]
	if err := root.selectRefs([]string{req.Source}); err != nil {
		return err
	}
	status, err := o.liveStatus(ctx, sb, root)
	if err != nil {
		return err
	}
	var selected []string
	if status.NeedsSource {
		if sb.ResumeSource.Kind == types.ResumeSourceSnapshot {
			// Share the cold binding, never the default whole-machine scope.
			// Both are owned by checkpoint GC and its persistent reader pins.
			root.view, root.alias = "sandbox", types.LiveColdAlias
			req.Source = sb.Import.ColdSource().Ref
		}
		inventory := root.source.SandboxRefs()
		for _, i := range root.source.WorkspaceIndexes[req.Name] {
			if i < 0 || i >= len(inventory) {
				return livesource.ErrInvalid
			}
			selected = append(selected, inventory[i])
		}
		if err = root.selectRefs(append([]string{req.Source}, root.localRefs(selected)...)); err != nil {
			return err
		}
		if err = os.MkdirAll(root.dir, 0700); err != nil {
			return err
		}
		if err = o.receiveOne(ctx, sb, types.TemplateID{}, root); err != nil {
			return err
		}
	}
	probe := *req
	probe.Operation = "live-dependencies"
	members, err := o.callWorkspaceStorage(ctx, sb.ManifestKey, probe)
	if err != nil {
		return err
	}
	if status.NeedsSource {
		if !slices.Equal(selected, members.LiveRefs) {
			return livesource.ErrInvalid
		}
		return nil
	}
	if len(members.LiveRefs) == 0 {
		return nil
	}
	if err = root.selectRefs(root.localRefs(members.LiveRefs)); err != nil {
		return err
	}
	return o.receiveOne(ctx, sb, types.TemplateID{}, root)
}

func (o *Orchestrator) callWorkspaceStorage(ctx context.Context, key string, req workspacedisk.Request, input ...*os.File) (workspacedisk.Result, error) {
	var result workspacedisk.Result
	raw, err := json.Marshal(req)
	if err != nil {
		return result, err
	}
	cmd := helperexec.CommandContext(ctx, o.executables.OrchestratorCtl(), "workspace-storage")
	cmd.Env = append(os.Environ(), manifest.CustomerKeyEnv+"="+key)
	cmd.ExtraFiles = input
	inheritSourceOperation(ctx, cmd)
	limit := rtconfig.MaxPortableConfigBytes
	if req.Operation == "live-plan" {
		limit = 4 * rtconfig.MaxPortableConfigBytes
	}
	if req.Operation == "export" {
		limit = workspacedisk.MaxExportResultBytes
	}
	output := &snapshotCheckOutput{limit: limit}
	stderr := &snapshotCheckOutput{limit: 4 << 10}
	cmd.Stdin = bytes.NewReader(raw)
	cmd.Stdout = output
	cmd.Stderr = stderr
	if req.Operation == "live-receive" {
		// An independent holder inherits stderr. An os/exec copy pipe would
		// keep Run waiting for the full transfer and trip WaitDelay.
		cmd.Stderr = os.Stderr
	}
	reset := req.Operation == "live-reset" || req.Operation == "reset-live-bind"
	if err := cmd.Run(); err != nil || output.truncated || ctx.Err() != nil {
		o.log.Warn("workspace storage helper result unavailable", "err", err, "context_err", ctx.Err(), "stderr", stderr.String(), "output_truncated", output.truncated)
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
		if reset && (output.truncated || cmd.ProcessState != nil && (cmd.ProcessState.ExitCode() < 0 || cmd.ProcessState.ExitCode() == 75)) {
			return result, errResetInterrupted
		}
		return result, api.ErrWorkspaceUnavailable
	}
	if err := strictjson.Decode(output.Bytes(), &result); err != nil {
		if reset {
			return result, errResetInterrupted
		}
		return result, api.ErrWorkspaceUnavailable
	}
	switch result.Error {
	case "":
		return result, nil
	case "not_found":
		return result, api.ErrNotFound
	case "conflict":
		return result, api.ErrWorkspaceConflict
	case "permission":
		return result, api.ErrNotAllowed
	default:
		return result, api.ErrWorkspaceUnavailable
	}
}
