package orch

// Sandbox export/import turns a paused sandbox's portable resume artifact into either a
// reusable template or an opaque kmt1 migration token. The token preserves the
// logical sandbox state and service credentials while carrying only fingerprints
// of tenant API and manifest roots. The target obtains those roots from its own
// trusted key store before it can authenticate and decrypt the token.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"github.com/kuasar-sandbox/orchestrator/internal/migrationtoken"
	"github.com/kuasar-sandbox/orchestrator/internal/nodepath"
	"github.com/kuasar-sandbox/orchestrator/internal/sandboxcfg"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	artifactresult "github.com/kuasar-sandbox/sandboxer/pkg/artifact"
)

// ExportSandbox publishes a paused sandbox artifact, then returns either a
// reusable template id or an opaque kmt1 migration token. Publish does not hold
// the source lifecycle lock: an accepted resume may preempt a KMT export or
// detach a template export before the short source finalizer begins.
func (o *Orchestrator) ExportSandbox(ctx context.Context, apiKey, sid string, toTemplate, keepSource bool, checkpointID string) (types.ExportResult, error) {
	if checkpointID != "" && keepSource {
		return types.ExportResult{}, fmt.Errorf("%w: checkpoint export always consumes the checkpoint", api.ErrBadRequest)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return types.ExportResult{}, err
	}
	if apiKey == "" {
		return types.ExportResult{}, fmt.Errorf("export-sandbox: API key is required: %w", api.ErrNotAllowed)
	}
	lifecycleCtx := o.launchContext()
	finishOperation, err := o.acceptedOps.Begin(lifecycleCtx)
	if err != nil {
		return types.ExportResult{}, fmt.Errorf("orch: lifecycle is stopping: %w", err)
	}
	opCtx, cancelUpload := context.WithCancelCause(ctx)
	stopLifecycle := context.AfterFunc(lifecycleCtx, func() {
		cancelUpload(context.Cause(lifecycleCtx))
	})

	var (
		source        *types.Sandbox
		tmpl          types.TemplateID
		attempt       *exportAttempt
		releaseSource func()
	)
	defer func() {
		stopLifecycle()
		cancelUpload(nil)
		if releaseSource != nil {
			releaseSource()
		}
		o.exports.Finish(attempt)
		if attempt != nil {
			o.requestDiskCheckpointRelease(sid)
		}
		finishOperation()
	}()
	var waiting pausedRetirementWait
	var waitingSource types.ResumeSource
	for {
		guardCtx, unlock, err := o.lockLifecycleMutation(opCtx, sid)
		if err != nil {
			return types.ExportResult{}, err
		}
		sb, err := o.st.Get(opCtx, sid)
		if err != nil {
			unlock()
			return types.ExportResult{}, err
		}
		if !ownsSandbox(sb, apiKey) {
			unlock()
			return types.ExportResult{}, api.ErrNotFound
		}
		if checkpointID != "" || !keepSource {
			if err = o.st.CheckLiveProtection(guardCtx, sid, checkpointID, false); err != nil {
				unlock()
				return types.ExportResult{}, err
			}
		}
		if waiting.first != nil {
			if !waiting.sameInstance(sb) {
				unlock()
				return types.ExportResult{}, api.ErrNotFound
			}
			if !waiting.samePause(sb) {
				unlock()
				return types.ExportResult{}, exportPreemptedError(sid)
			}
		}
		if sb.State == types.StateDeleting {
			unlock()
			return types.ExportResult{}, api.ErrSandboxChanged
		}
		savedSource := sb.ResumeSource
		if checkpointID != "" {
			checkpoint, err := o.st.Checkpoint(opCtx, sid, checkpointID)
			if err != nil {
				unlock()
				return types.ExportResult{}, err
			}
			if checkpoint == nil || checkpoint.ID != checkpointID {
				unlock()
				return types.ExportResult{}, api.ErrNotFound
			}
			savedSource = checkpoint.Source
			if waiting.first != nil && savedSource != waitingSource {
				unlock()
				return types.ExportResult{}, api.ErrNotFound
			}
		} else if sb.State != types.StatePaused || !sb.ResumeSource.Valid() {
			unlock()
			return types.ExportResult{}, fmt.Errorf("export-sandbox: pause %s first (e2b sandbox pause %s): %w", sid, sid, api.ErrBadRequest)
		}
		tmpl, err = types.ParseTemplateID(sb.TemplateID)
		if err != nil {
			unlock()
			return types.ExportResult{}, err
		}
		if sb.Profile != tmpl.Profile {
			unlock()
			return types.ExportResult{}, fmt.Errorf("export-sandbox: sandbox profile %q does not match template profile %q", sb.Profile, tmpl.Profile)
		}
		if strings.HasPrefix(savedSource.Ref, "live://") {
			if err := o.prepareLiveExportGrant(guardCtx, sb, savedSource); err != nil {
				unlock()
				return types.ExportResult{}, err
			}
		} else if !types.IsPortableRef(savedSource.Ref) {
			if _, err := o.ownedLocalArtifactDir(sb, savedSource); err != nil {
				unlock()
				return types.ExportResult{}, err
			}
			if g := sourceGrant(guardCtx); g == nil || g.file == nil {
				unlock()
				return types.ExportResult{}, fmt.Errorf("export-sandbox: local source BaseDir is missing")
			}
		}

		// Retire paused runner/artifact ownership before publication owns the
		// source. Resume can then proceed without waiting for this upload.
		if sb.State == types.StatePaused {
			beforeRunID, beforePort, beforeRunDir := sb.RunID, sb.VswitchPort, sb.RunDir
			cleanupErr := o.cleanupPausedOwnership(guardCtx, sb)
			o.recordPausedCleanupProgress(sb, beforeRunID, beforePort, beforeRunDir)
			if cleanupErr != nil {
				o.startPausedCleanupRetry(sid)
				unlock()
				// Pause may return just before the holder retires its parent.
				// Retry only the bare pending signal, never a joined cleanup
				// failure. Both lifecycle and source locks are free while waiting.
				if cleanupErr == errRetirementPending {
					if waiting.first == nil {
						waitingSource = savedSource
					}
					if err := waiting.wait(opCtx, sb); err != nil {
						return types.ExportResult{}, err
					}
					continue
				}
				return types.ExportResult{}, fmt.Errorf("export-sandbox: paused source cleanup: %w", cleanupErr)
			}
		}
		source = cloneSandbox(sb)
		source.ResumeSource = savedSource
		opCtx, releaseSource, err = retainSourceOperation(guardCtx)
		if err != nil {
			unlock()
			return types.ExportResult{}, err
		}
		var started bool
		attempt, started = o.exports.Begin(sid, source.ResumeSource, toTemplate, checkpointID, cancelUpload)
		unlock()
		if started {
			break
		}
		releaseSource()
		releaseSource = nil
	}

	// Phase one only publishes and prepares the immutable result. It never
	// mutates the source row, cache, route, or local checkpoint.
	artifact := source.ResumeSource
	report := artifactresult.PublishReport{SandboxRef: artifact.Ref}
	if artifact.Kind == types.ResumeSourceSnapshot {
		report.SnapshotRef, report.SandboxRef = artifact.Ref, artifact.SandboxRef
	}
	if !types.IsPortableRef(artifact.Ref) {
		if _, err := o.ownedLocalArtifactDir(source, artifact); err != nil {
			return types.ExportResult{}, err
		}
		if strings.HasPrefix(artifact.Ref, "live://") {
			if err := o.receiveLive(opCtx, source, tmpl); err != nil {
				return types.ExportResult{}, err
			}
		}
		publish := o.promote
		if o.artifactPublisher != nil {
			publish = o.artifactPublisher
		}
		published, err := publish(opCtx, source, artifact)
		if err != nil {
			if o.exports.State(attempt) == exportPreempted {
				return types.ExportResult{}, exportPreemptedError(sid)
			}
			return types.ExportResult{}, err
		}
		if err := published.Validate(artifactRole(artifact.Kind)); err != nil {
			return types.ExportResult{}, fmt.Errorf("export-sandbox: publisher changed or returned an invalid %s source", artifact.Kind)
		}
		report = published
		artifact.Ref = report.SandboxRef
		if artifact.Kind == types.ResumeSourceSnapshot {
			artifact.Ref, artifact.SandboxRef = report.SnapshotRef, report.SandboxRef
		}
	}

	var states []workspace.FrozenStatus
	version := uint16(1)
	v2 := o.cfg.Checkpoint.MigrationV2 && !toTemplate
	if v2 && matchesPortableImport(source.Import, artifact) {
		// The authenticated snapshot root already carries the runtime.
		// Reissuing the same portable view must not require opening E.
		version, states = 2, source.Import.Status
	} else if v2 {
		catalog, err := o.workspaceArchiveOperation(opCtx, source, "catalog", "")
		if err != nil {
			return types.ExportResult{}, err
		}
		if catalog.Catalog == nil {
			return types.ExportResult{}, api.ErrWorkspaceUnavailable
		}
		version, states = 2, catalog.Catalog.Status
		if artifact.Kind == types.ResumeSourceSnapshot {
			ref, err := manifest.ParseRef(artifact.Ref)
			captured := catalog.Catalog.Runtime
			if err != nil || captured.IsZero() || !ref.Runtime.IsZero() && ref.Runtime != captured {
				return types.ExportResult{}, migrationtoken.ErrInvalidPayload
			}
			ref.Runtime = captured
			for i, r := range report.SnapshotRefs {
				if r == artifact.Ref {
					report.SnapshotRefs[i] = ref.String()
				}
			}
			slices.Sort(report.SnapshotRefs)
			artifact.Ref = ref.String()
			report.SnapshotRef = artifact.Ref
		}
	}
	if err := report.Validate(artifactRole(artifact.Kind)); err != nil {
		return types.ExportResult{}, err
	}

	if o.exports.State(attempt) == exportPreempted {
		return types.ExportResult{}, exportPreemptedError(sid)
	}
	if err := opCtx.Err(); err != nil {
		return types.ExportResult{}, context.Cause(opCtx)
	}
	var result string
	if toTemplate {
		kind := types.KindSnp
		if artifact.Kind == types.ResumeSourceSandbox {
			kind = types.KindSbx
		}
		result = types.TemplateID{Profile: tmpl.Profile, Kind: kind, Ref: artifact.Ref}.String()
		if _, err := types.ParseTemplateID(result); err != nil {
			return types.ExportResult{}, fmt.Errorf("export-sandbox: artifact template: %w", err)
		}
	} else {
		var err error
		result, err = o.mintVersionedToken(opCtx, source, artifact, nil, states, version)
		if err != nil {
			if o.exports.State(attempt) == exportPreempted {
				return types.ExportResult{}, exportPreemptedError(sid)
			}
			return types.ExportResult{}, err
		}
	}

	response := types.ExportResult{Result: result, PublishReport: report}
	if err := response.Validate(); err != nil {
		return types.ExportResult{}, err
	}

	// A detached template result no longer owns source finalization. Returning it
	// directly also keeps accepted resume launch commits independent of upload.
	switch o.exports.State(attempt) {
	case exportPreempted:
		return types.ExportResult{}, exportPreemptedError(sid)
	}
	if err := lifecycleCtx.Err(); err != nil {
		return types.ExportResult{}, fmt.Errorf("orch: lifecycle is stopping: %w", err)
	}
	if err := opCtx.Err(); err != nil {
		return types.ExportResult{}, context.Cause(opCtx)
	}
	if o.exports.State(attempt) == exportDetached {
		return response, nil
	}

	// Phase two has one short linearization point against Resume. Once this lock
	// is held and BeginFinalize succeeds, Resume waits for the durable source
	// mutation. Physical deletion belongs to the common asynchronous finalizer.
	unlock := o.lifecycle.Lock(sid)
	defer unlock()
	if o.exports.State(attempt) == exportPreempted {
		return types.ExportResult{}, exportPreemptedError(sid)
	}
	if err := lifecycleCtx.Err(); err != nil {
		return types.ExportResult{}, fmt.Errorf("orch: lifecycle is stopping: %w", err)
	}
	if err := opCtx.Err(); err != nil {
		return types.ExportResult{}, context.Cause(opCtx)
	}
	switch o.exports.BeginFinalize(attempt) {
	case exportPreempted:
		return types.ExportResult{}, exportPreemptedError(sid)
	case exportDetached:
		return response, nil
	case exportFinalizing:
	default:
		return types.ExportResult{}, fmt.Errorf("export-sandbox: invalid export attempt state")
	}

	// Request/lifecycle cancellation may abandon export before BeginFinalize,
	// but it cannot split an already-won durable source commit. Preserve context
	// values while finishing this bounded local critical section.
	finalizeCtx, cancelFinalize := context.WithTimeout(context.WithoutCancel(opCtx), 30*time.Second)
	defer cancelFinalize()
	current, err := o.st.Get(finalizeCtx, sid)
	if err != nil {
		return types.ExportResult{}, err
	}
	if checkpointID != "" {
		if current == nil || current.InstanceID != source.InstanceID || current.State == types.StateDeleting || current.CreatedUnix != source.CreatedUnix || current.BaseDir != source.BaseDir {
			return types.ExportResult{}, api.ErrNotFound
		}
		changed, err := o.st.DeleteCheckpoint(finalizeCtx, sid, checkpointID)
		if err != nil {
			return types.ExportResult{}, err
		}
		if !changed {
			return types.ExportResult{}, api.ErrNotFound
		}
		o.cleanupConsumedCheckpoint(finalizeCtx, current)
		return response, nil
	}
	if current == nil || current.State != types.StatePaused || current.ResumeSource != attempt.source ||
		current.CreatedUnix != source.CreatedUnix || current.TemplateID != source.TemplateID ||
		current.StableID() != source.StableID() {
		return types.ExportResult{}, exportPreemptedError(sid)
	}
	exportKind := "kmt"
	if toTemplate {
		exportKind = "template"
	}
	o.log.Info("export won source finalization", "sid", sid, "export_kind", exportKind, "keep_source", keepSource)

	if keepSource {
		// Admission has already completed any pending paused cleanup. This
		// finalization retains its ResumeSource and required artifacts, so the
		// source still resumes from the same paused state after publication.
		return response, nil
	}
	if err := o.validateSandboxCleanupPaths(current); err != nil {
		return types.ExportResult{}, err
	}
	// Use the lock-held acceptance entry: the outer Delete path would wait on
	// this export's own completion fence. Once deleting is durable, its worker
	// owns all local cleanup and retries independently of the HTTP request.
	if _, err := o.acceptSandboxDeleteLocked(finalizeCtx, current); err != nil {
		return types.ExportResult{}, fmt.Errorf("export-sandbox: delete source %s: %w", sid, err)
	}
	return response, nil
}

// ownedLocalArtifactDir returns the trusted publication directory for a
// node-local pause artifact. The exact path is a capture invariant, not a value
// trusted merely because it was persisted in a row: malformed state must fail
// closed before sandbox-ctl reads it.
func (o *Orchestrator) ownedLocalArtifactDir(sb *types.Sandbox, source types.ResumeSource) (string, error) {
	if sb == nil || sb.ID == "" || sb.BaseDir == "" {
		return "", fmt.Errorf("export-sandbox: local artifact owner is incomplete")
	}
	wantBaseDir := nodepath.SandboxBaseDir(o.cfg.Paths.BaseRoot, sb.ID)
	if sb.BaseDir != wantBaseDir {
		return "", fmt.Errorf("export-sandbox: sandbox BaseDir %q does not match canonical path %q", sb.BaseDir, wantBaseDir)
	}
	dir := filepath.Join(wantBaseDir, "checkpoint")
	if !source.Valid() {
		return "", fmt.Errorf("export-sandbox: incomplete local source")
	}
	if sb.Import != nil && sb.Import.Root != nil && strings.HasPrefix(source.Ref, "live://") {
		original := sb.Import.Original
		if sb.Import.Cold && original.Kind == types.ResumeSourceSnapshot {
			original = sb.Import.ColdSource()
		}
		if original != source {
			return "", api.ErrWorkspaceConflict
		}
		return dir, nil
	}
	check := func(raw string, role types.ResumeSourceKind) error {
		if types.IsPortableRef(raw) {
			return nil
		}
		if !strings.HasPrefix(raw, "file://") {
			if filepath.Clean(raw) == filepath.Join(dir, sb.ID+"."+string(role)) {
				return nil
			}
			return fmt.Errorf("export-sandbox: local %s source is outside its owned capture path", role)
		}
		ref, err := manifest.ParseRef(raw)
		if err != nil || ref.Location != "" || ref.Digest == "" ||
			ref.Path != filepath.Base(ref.Path) || ref.Path == "." || ref.Path == ".." || strings.ContainsAny(ref.Path, `/\`) ||
			(!strings.HasSuffix(ref.Path, ".bundle") && !strings.HasSuffix(ref.Path, "."+string(role))) {
			return fmt.Errorf("export-sandbox: local %s source is outside its owned capture path", role)
		}
		return nil
	}
	if err := check(source.Ref, source.Kind); err != nil {
		return "", err
	}
	if source.Kind == types.ResumeSourceSnapshot {
		if err := check(source.SandboxRef, types.ResumeSourceSandbox); err != nil {
			return "", err
		}
	}
	return dir, nil
}

// Only an unstarted ordinary V2 import has authenticated status for this
// exact portable pair (or the disk-only projection selected at import).
func matchesPortableImport(m *types.ImportState, selected types.ResumeSource) bool {
	if m == nil || !m.Imported || m.Root != nil || m.EverRan || !types.IsPortableRef(selected.Ref) {
		return false
	}
	want := m.Original
	if m.Cold && want.Kind == types.ResumeSourceSnapshot {
		want = types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: want.SandboxRef}
	}
	return selected == want
}

func exportPreemptedError(sid string) error {
	return fmt.Errorf("export-sandbox: resume accepted for %s: %w", sid, api.ErrExportPreempted)
}

// mintSandboxToken seals a complete portable sandbox record. There is no API-key
// gate here; ExportSandbox performs object authorization before calling it.
func (o *Orchestrator) mintSandboxToken(sb *types.Sandbox, source types.ResumeSource) (string, error) {
	return o.mintSandboxTokenContext(context.Background(), sb, source)
}

func (o *Orchestrator) mintSandboxTokenContext(ctx context.Context, sb *types.Sandbox, source types.ResumeSource) (string, error) {
	return o.mintVersionedToken(ctx, sb, source, nil, nil, 1)
}

func (o *Orchestrator) mintVersionedToken(ctx context.Context, sb *types.Sandbox, source types.ResumeSource, live *livesource.Source, states []workspace.FrozenStatus, version uint16) (string, error) {
	if sb == nil {
		return "", fmt.Errorf("mint migration token: sandbox is required")
	}
	if !source.Valid() || live == nil && !types.IsPortableRef(source.Ref) {
		return "", fmt.Errorf("mint migration token: portable resume source is required")
	}
	tmpl, err := types.ParseTemplateID(sb.TemplateID)
	if err != nil {
		return "", fmt.Errorf("mint migration token: template: %w", err)
	}
	if sb.Profile != tmpl.Profile {
		return "", fmt.Errorf("mint migration token: sandbox profile %q does not match template profile %q", sb.Profile, tmpl.Profile)
	}
	templateID := sb.TemplateID
	if tmpl.Live() && live == nil {
		kind := types.KindSbx
		if source.Kind == types.ResumeSourceSnapshot {
			kind = types.KindSnp
		}
		templateID = types.TemplateID{Profile: sb.Profile, Kind: kind, Ref: source.Ref}.String()
	}
	var dig string
	var rt manifest.RuntimeIdentity
	if version == 2 && source.Kind == types.ResumeSourceSnapshot {
		ref, e := manifest.ParseRef(source.Ref)
		if e != nil || ref.Runtime.IsZero() {
			return "", migrationtoken.ErrInvalidPayload
		}
		rt = ref.Runtime
		dig = rt.Digest
	} else if live != nil {
		dig, err = o.liveRuntime.sum(o.runtimeFileFor(tmpl.Profile), sha256Reader)
	} else {
		dig, err = sha256File(o.runtimeFileFor(tmpl.Profile))
	}
	if err != nil {
		return "", fmt.Errorf("mint migration token: hash runtime: %w", err)
	}
	if tmpl.Live() && live != nil {
		templateID, err = liveTemplateID(sb.Profile, live.Route, rt)
		if err != nil {
			return "", err
		}
	}
	apiFingerprint, err := store.APISecretHash(sb.APISecret)
	if err != nil {
		return "", fmt.Errorf("mint migration token: API secret fingerprint: %w", err)
	}
	pair, material, err := migrationKeyMaterial(ctx, store.KeyPair{APISecret: sb.APISecret, ManifestKey: sb.ManifestKey, ManifestKeyFingerprint: sb.ManifestKeyFingerprint})
	if err != nil {
		return "", fmt.Errorf("mint migration token: manifest key fingerprint: %w", err)
	}
	plan := sb.WorkspacePlan
	if version == 2 {
		plan = nil
		for _, state := range states {
			plan = append(plan, workspace.Prepared{Name: state.Name, Mounts: state.Mounts})
		}
	}
	metadata, err := sandboxcfg.NormalizeResourceMetadata(workspace.SetTopology(sb.Metadata, plan))
	if err != nil {
		return "", fmt.Errorf("mint migration token: portable resource metadata: %w", err)
	}
	metadata, err = sandboxcfg.NormalizeTrafficMetadata(metadata)
	if err != nil {
		return "", fmt.Errorf("mint migration token: portable traffic metadata: %w", err)
	}
	trafficSpec, err := sandboxcfg.ParseSpec(metadata)
	if err != nil {
		return "", fmt.Errorf("mint migration token: portable traffic metadata: %w", err)
	}
	if err := sandboxcfg.ValidateTrafficForProfile(sb.Profile, trafficSpec.Traffic); err != nil {
		return "", fmt.Errorf("mint migration token: portable traffic metadata: %w", err)
	}
	return migrationtoken.SealContext(ctx,
		material,
		migrationtoken.MigrationTokenPayloadV1{
			Version: version, LiveSource: live, WorkspaceStatus: states,
			NodeSandboxID:          sb.ID,
			StableID:               sb.StableID(),
			APISecretFingerprint:   apiFingerprint,
			ManifestKeyFingerprint: pair.ManifestKeyFingerprint,
			TemplateID:             templateID,
			Profile:                string(sb.Profile),
			RuntimeDigest:          dig,
			ResumeSourceKind:       source.Kind,
			ResumeSourceRef:        source.Ref,
			ResumeSandboxRef:       source.SandboxRef,
			Env:                    sb.Env,
			Metadata:               metadata,
			CreatedUnix:            sb.CreatedUnix,
			DeadlineUnix:           sb.DeadlineUnix,
			AutoPauseMemory:        sb.AutoPauseMemory, IdleTimeout: types.CloneIdleTimeout(sb.IdleTimeout),
			AutoReset:          sb.AutoReset,
			ServiceSecret:      sb.ServiceSecret,
			EnvdAccessToken:    sb.EnvdAccessToken,
			TrafficAccessToken: sb.TrafficAccessToken,
			ForwardAccessToken: sb.ForwardAccessToken,
		},
	)
}

// migrationKeyMaterial binds one operation to the retained manifest identity.
// The temporary canonical hex is only a protocol input; pair keeps the original
// carrier for persistence and task delivery, including repeated import checks.
func migrationKeyMaterial(ctx context.Context, pair store.KeyPair) (store.KeyPair, migrationtoken.KeyMaterial, error) {
	pair, err := store.ResolveKeyPair(ctx, pair)
	if err != nil {
		return store.KeyPair{}, migrationtoken.KeyMaterial{}, err
	}
	raw, ok := pair.ManifestKeyBytes()
	if !ok {
		return store.KeyPair{}, migrationtoken.KeyMaterial{}, fmt.Errorf("migration key was not bound")
	}
	defer clear(raw[:])
	return pair, migrationtoken.KeyMaterial{APISecret: pair.APISecret, ManifestKey: hex.EncodeToString(raw[:])}, nil
}

// ImportSandbox authenticates the caller's paired tenant roots and inserts the
// token as a paused standalone sandbox. An empty targetID reuses the source
// NodeSandboxID; a non-empty targetID replaces only the node-local identity.
func (o *Orchestrator) ImportSandbox(ctx context.Context, apiKey, token, targetID string, options api.ImportOptions) (string, error) {
	if apiKey == "" {
		return "", fmt.Errorf("import-sandbox: API key is required: %w", api.ErrNotAllowed)
	}
	// The tenant key must be on this node (manifest-key add) — same precondition as
	// create — and the api key must resolve to it.
	pair, err := o.resolveAllowed(ctx, apiKey)
	if err != nil {
		return "", err
	}
	if pair.APISecret == "" {
		return "", fmt.Errorf("import-sandbox: credential pair is not installed: %w", api.ErrNotAllowed)
	}
	sb, err := o.importSandboxWithKeyOptions(ctx, pair, token, targetID, migrationtoken.Expectations{}, nil, 0, options, standaloneMMDSImport{explicit: true})
	if err != nil {
		return "", err
	}
	return sb.ID, nil
}

// importSandboxWithKey is the shared synchronous KMT import core. expected and
// cluster are trusted caller inputs: standalone import passes zero values, while
// cluster commands can constrain the token StableID/profile/runtime and attach
// system-owned Group/RouteKey state. A positive deadlineOverride is written as
// part of the insert; zero preserves the token deadline. The token never
// supplies trusted cluster context.
func (o *Orchestrator) importSandboxWithKey(
	ctx context.Context,
	pair store.KeyPair,
	token, targetID string,
	expected migrationtoken.Expectations,
	cluster *types.ClusterSandboxContext,
	deadlineOverride int64,
	options api.ImportOptions,
) (*types.Sandbox, error) {
	return o.importSandboxWithKeyOptions(ctx, pair, token, targetID, expected, cluster, deadlineOverride, options, standaloneMMDSImport{})
}

type standaloneMMDSImport struct {
	explicit      bool
	routesPresent bool
	routesJSON    string
	routesDigest  string
	secretValues  store.MMDSRouteSecretValues
}

func (o *Orchestrator) importSandboxWithKeyOptions(
	ctx context.Context,
	pair store.KeyPair,
	token, targetID string,
	expected migrationtoken.Expectations,
	cluster *types.ClusterSandboxContext,
	deadlineOverride int64,
	options api.ImportOptions,
	mmdsImport standaloneMMDSImport,
) (*types.Sandbox, error) {
	endAdmission, admitted := o.maintenance.begin(true)
	if !admitted {
		return nil, api.ErrResourceUnavailable
	}
	defer endAdmission()
	if targetID != "" && !types.ValidLocalSandboxID(targetID) {
		return nil, fmt.Errorf("import-sandbox: invalid target sandbox ID: %w", api.ErrBadRequest)
	}
	pair, material, err := migrationKeyMaterial(ctx, pair)
	if err != nil {
		return nil, fmt.Errorf("import-sandbox: resolve migration key: %w", err)
	}
	payload, err := migrationtoken.OpenContext(ctx,
		material,
		token,
	)
	if err != nil {
		return nil, fmt.Errorf("import-sandbox: open migration token: %w", err)
	}
	// The token StableID later keys the entity's publication location names
	// (reflocation.PublicationName), so admission enforces the same opaque-id
	// contract local IDs satisfy; a malformed identity would otherwise surface
	// only as an export-time Resolve failure.
	if !types.ValidLocalSandboxID(payload.StableID) {
		return nil, fmt.Errorf("import-sandbox: invalid stable ID: %w", api.ErrBadRequest)
	}
	if err := migrationtoken.ValidateExpectations(payload, expected); err != nil {
		return nil, fmt.Errorf("import-sandbox: validate target: %w", err)
	}
	profile, err := types.ParseProfile(payload.Profile)
	if err != nil {
		return nil, fmt.Errorf("import-sandbox: profile: %w", err)
	}
	// Validate the authenticated original S/E pair before projecting it. The V1
	// RuntimeDigest remains a legacy signing field, not source compatibility.
	source := types.ResumeSource{Kind: payload.ResumeSourceKind, Ref: payload.ResumeSourceRef, SandboxRef: payload.ResumeSandboxRef}
	if _, err := types.ResolveLaunchMode(source, types.ResumeModeForMemory(options.Memory)); err != nil {
		return nil, fmt.Errorf("import-sandbox: %w", err)
	}
	if options.Memory != nil && !*options.Memory && source.Kind == types.ResumeSourceSnapshot {
		source = types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: source.SandboxRef}
	}
	if targetID == "" {
		targetID = payload.NodeSandboxID
	}
	if !types.ValidLocalSandboxID(targetID) {
		return nil, fmt.Errorf("import-sandbox: invalid target sandbox ID: %w", api.ErrBadRequest)
	}

	var trustedCluster *types.ClusterSandboxContext
	metadata, err := migrationSandboxMetadata(payload.Metadata)
	if err != nil {
		return nil, fmt.Errorf("import-sandbox: token resource metadata: %w: %v", migrationtoken.ErrInvalidPayload, err)
	}
	trafficSpec, err := sandboxcfg.ParseSpec(metadata)
	if err != nil {
		return nil, fmt.Errorf("import-sandbox: token traffic metadata: %w: %v", migrationtoken.ErrInvalidPayload, err)
	}
	if err := sandboxcfg.ValidateTrafficForProfile(profile, trafficSpec.Traffic); err != nil {
		return nil, fmt.Errorf("import-sandbox: token traffic metadata: %w: %v", migrationtoken.ErrInvalidPayload, err)
	}
	var mmdsRoutes []sandboxcfg.MMDSRoute
	if raw, present := metadata[sandboxcfg.NsMMDS]; present {
		var routesJSON string
		mmdsRoutes, routesJSON, err = sandboxcfg.ValidatePersistedMMDSRoutes(raw, o.mmdsPolicy())
		if err != nil {
			return nil, fmt.Errorf("import-sandbox: token MMDS routes: %w: %v", migrationtoken.ErrInvalidPayload, err)
		}
		// Routes always come from the authenticated migration token. The
		// standalone CONNECT path may add initial values, but it cannot replace
		// this portable declaration or its digest.
		metadata[sandboxcfg.NsMMDS] = routesJSON
		mmdsImport.routesPresent = true
		mmdsImport.routesJSON = routesJSON
		mmdsImport.routesDigest = sandboxcfg.MMDSRoutesDigest(routesJSON)
	} else if mmdsImport.routesPresent || len(mmdsImport.secretValues) != 0 {
		return nil, fmt.Errorf("import-sandbox: request MMDS secrets without token routes: %w", migrationtoken.ErrInvalidPayload)
	}
	if cluster != nil {
		trustedCluster = &types.ClusterSandboxContext{Group: cluster.Group, RouteKey: cluster.RouteKey}
		metadata = clusterSandboxMetadata(metadata)
	}
	sb := &types.Sandbox{
		ID:                     targetID,
		Profile:                profile,
		Cluster:                trustedCluster,
		StableIDValue:          payload.StableID,
		TemplateID:             payload.TemplateID,
		State:                  types.StatePaused,
		DeadlineUnix:           payload.DeadlineUnix,
		CreatedUnix:            payload.CreatedUnix,
		RunDir:                 nodepath.SandboxRunDir(o.cfg.Paths.RunRoot, targetID),
		BaseDir:                nodepath.SandboxBaseDir(o.cfg.Paths.BaseRoot, targetID),
		APISecret:              pair.APISecret,
		ManifestKey:            pair.ManifestKey,
		ManifestKeyFingerprint: pair.ManifestKeyFingerprint,
		ResumeSource:           source,
		AutoPauseMemory:        payload.AutoPauseMemory, IdleTimeout: types.CloneIdleTimeout(payload.IdleTimeout),
		AutoReset:          payload.AutoReset,
		ServiceSecret:      payload.ServiceSecret,
		EnvdAccessToken:    payload.EnvdAccessToken,
		TrafficAccessToken: payload.TrafficAccessToken,
		ForwardAccessToken: payload.ForwardAccessToken,
		Metadata:           metadata,
		Env:                payload.Env,
	}
	if payload.Version == 2 {
		sb.Import = &types.ImportState{Imported: true, Origin: payload.NodeSandboxID, Original: types.ResumeSource{Kind: payload.ResumeSourceKind, Ref: payload.ResumeSourceRef, SandboxRef: payload.ResumeSandboxRef}, Root: payload.LiveSource, Cold: source.Kind != types.ResumeSourceSnapshot, Status: payload.WorkspaceStatus}
		if sb.LiveSandboxOnly() {
			sb.ResumeSource = sb.Import.ColdSource()
		}
		for _, d := range payload.WorkspaceStatus {
			sb.WorkspacePlan = append(sb.WorkspacePlan, workspace.Prepared{Name: d.Name, Mounts: d.Mounts})
		}
		if payload.LiveSource != nil && payload.LiveSource.Expired(time.Now().UnixMilli()) {
			return nil, api.ErrWorkspaceConflict
		}
	}
	if deadlineOverride > 0 {
		sb.DeadlineUnix = deadlineOverride
	}
	if profile == types.ProfileE2B {
		sb.EnvdUDS = sb.RunDir + "/envd.sock"
		sb.CiUDS = sb.RunDir + "/ci.sock"
	}
	if mmdsImport.routesPresent {
		if err := validateMMDSRouteEntry(sb, mmdsRoutes, mmdsImport.secretValues); err != nil {
			return nil, fmt.Errorf("import-sandbox: MMDS route projection: %w: %v", migrationtoken.ErrInvalidPayload, err)
		}
	}
	if source.Kind == types.ResumeSourceSnapshot {
		// Keep the local admission budget through insertion: the node-link stream
		// itself is not canceled when the registry stops waiting for its ACK.
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, snapshotRuntimeAdmissionBudget)
		defer cancel()
		if err := o.checkImportedSnapshotRuntime(ctx, sb); err != nil {
			return nil, err
		}
	}
	if mmdsImport.explicit && payload.LiveSource != nil {
		unlock := o.lifecycle.Lock(sb.ID)
		defer unlock()
		prior, err := o.st.Get(ctx, sb.ID)
		if err != nil {
			return nil, err
		}
		if prior != nil {
			return o.refreshImport(ctx, prior, sb)
		}
	}
	unlockEvent := o.lockExtensionSandboxEvent(sb.ID)
	defer unlockEventFence(unlockEvent)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var insertErr error
	if mmdsImport.routesPresent {
		insertErr = o.st.InsertSandboxWithMMDSRouteSecretValues(ctx, sb, mmdsImport.routesDigest, mmdsImport.secretValues)
	} else {
		insertErr = o.st.InsertSandbox(ctx, sb)
	}
	if insertErr != nil {
		if errors.Is(insertErr, store.ErrSandboxExists) {
			return nil, fmt.Errorf("import-sandbox: %w", api.ErrAlreadyExists)
		}
		return nil, fmt.Errorf("import-sandbox: insert target %s: %w", targetID, insertErr)
	}
	o.observeSandboxUpsert(sb)
	return sb, nil
}

func (o *Orchestrator) prepareStandaloneTargetWithMMDS(ctx context.Context, id, apiKey, token string, requestMetadata map[string]string, header *string, options api.ImportOptions) (*types.Sandbox, error) {
	pair, err := o.resolveAllowed(ctx, apiKey)
	if err != nil {
		return nil, err
	}
	if pair.APISecret == "" {
		return nil, fmt.Errorf("import-sandbox: credential pair is not installed: %w", api.ErrNotAllowed)
	}
	pair, material, err := migrationKeyMaterial(ctx, pair)
	if err != nil {
		return nil, fmt.Errorf("import-sandbox: resolve migration key: %w", err)
	}
	payload, err := migrationtoken.OpenContext(ctx,
		material,
		token,
	)
	if err != nil {
		return nil, fmt.Errorf("import-sandbox: open migration token: %w", err)
	}

	var tokenRoutes []sandboxcfg.MMDSRoute
	var routesJSON string
	routesPresent := false
	if raw, ok := payload.Metadata[sandboxcfg.NsMMDS]; ok {
		tokenRoutes, routesJSON, err = sandboxcfg.ValidatePersistedMMDSRoutes(raw, o.mmdsPolicy())
		if err != nil {
			return nil, fmt.Errorf("import-sandbox: token MMDS routes: %w: %v", migrationtoken.ErrInvalidPayload, err)
		}
		routesPresent = true
	}
	requestMMDS := map[string]string(nil)
	if raw, ok := requestMetadata[sandboxcfg.NsMMDS]; ok {
		requestMMDS = map[string]string{sandboxcfg.NsMMDS: raw}
	}
	values, err := sandboxcfg.ExtractMMDSImportSecrets(requestMMDS, header, tokenRoutes, o.mmdsPolicy())
	if err != nil {
		return nil, fmt.Errorf("import-sandbox: request MMDS secrets: %w: %v", api.ErrBadRequest, err)
	}

	imported, err := o.importSandboxWithKeyOptions(
		ctx, pair, token, id, migrationtoken.Expectations{}, nil, 0, options,
		standaloneMMDSImport{
			routesPresent: routesPresent,
			routesJSON:    routesJSON,
			routesDigest:  sandboxcfg.MMDSRoutesDigest(routesJSON),
			secretValues:  store.MMDSRouteSecretValues(values),
		},
	)
	if err != nil {
		if !errors.Is(err, api.ErrAlreadyExists) {
			return nil, err
		}
		// A concurrent import won. Its row and secret blob are authoritative;
		// ignore this request's token and values from this point onward.
		imported, err = o.st.Get(ctx, id)
		if err != nil {
			return nil, err
		}
	}
	if !ownsSandbox(imported, apiKey) {
		return nil, api.ErrNotFound
	}
	return imported, nil
}

// migrationSandboxMetadata preserves ordinary portable metadata while ensuring
// the request-only credentials carrier can never re-enter metadata_json. The
// service credentials restored from KMT1 come only from their typed payload
// fields and are validated separately.
func migrationSandboxMetadata(metadata map[string]string) (map[string]string, error) {
	metadata = workspace.PublicMetadata(metadata)
	if metadata == nil {
		return nil, nil
	}
	cleaned := make(map[string]string, len(metadata))
	for key, value := range metadata {
		if key != sandboxcfg.NsCredentials {
			cleaned[key] = value
		}
	}
	cleaned, err := sandboxcfg.NormalizeResourceMetadata(cleaned)
	if err != nil {
		return nil, err
	}
	return sandboxcfg.NormalizeTrafficMetadata(cleaned)
}

// runtimeFileFor returns the guest runtime erofs path.
func (o *Orchestrator) runtimeFileFor(_ types.Profile) string {
	return o.cfg.Sandbox.Boot.Runtime
}

func sha256File(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	return sha256Reader(f)
}

func sha256Reader(r io.Reader) (string, error) {
	h := sha256.New()
	if _, err := io.Copy(h, r); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func artifactRole(kind types.ResumeSourceKind) artifactresult.LogicalRole {
	if kind == types.ResumeSourceSnapshot {
		return artifactresult.RoleSnapshot
	}
	return artifactresult.RoleSandbox
}
