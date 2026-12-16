package orch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/kuasar-sandbox/orchestrator/internal/helperexec"
	"github.com/kuasar-sandbox/orchestrator/internal/nodepath"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
)

// CheckpointMemoryReadersBusyExitCode is the internal checkpoint-cleanup
// command's deferred physical-GC result. Logical revocation may already have
// completed while memory readers continue protecting the files.
const CheckpointMemoryReadersBusyExitCode = 80

var errCheckpointMemoryReadersBusy = errors.New("checkpoint garbage collection is deferred by memory readers")

// cleanupCheckpoint runs under the SID lifecycle lock for a paused source,
// during ordinary cleanup or after its memory holder releases the files.
// Artifact interpretation stays in the tenant-key-bound tool process.
func (o *Orchestrator) cleanupCheckpoint(ctx context.Context, sb *types.Sandbox) error {
	_, err := o.inspectOrCleanupCheckpoint(ctx, sb, false)
	if errors.Is(err, errCheckpointMemoryReadersBusy) {
		o.log.Debug("checkpoint garbage collection deferred by memory readers", "sid", sb.ID)
		return nil
	}
	return err
}

func (o *Orchestrator) inspectOrCleanupCheckpoint(ctx context.Context, sb *types.Sandbox, inspect bool) ([]artifact.DiffCheckpointRef, error) {
	source := sb.ResumeSource
	current, err := o.st.Get(ctx, sb.ID)
	if err != nil {
		return nil, err
	}
	if current == nil || current.InstanceID != sb.InstanceID || current.State != sb.State || (!inspect && current.State != types.StatePaused) || current.ResumeSource != sb.ResumeSource || current.RunDir != sb.RunDir {
		return nil, fmt.Errorf("orch: checkpoint source ownership changed for %s", sb.ID)
	}
	dir := filepath.Join(nodepath.SandboxBaseDir(o.cfg.Paths.BaseRoot, sb.ID), "checkpoint")
	if !source.Empty() && !types.IsPortableRef(source.Ref) {
		dir, err = o.ownedLocalArtifactDir(sb, source)
		if err != nil {
			return nil, err
		}
	}
	// An export can retain this source while publishing outside the lock. Do not
	// wait for its completion here: publication needs this lock to finalize.
	ctx, release, err := o.trySourceOperation(ctx, sb)
	if err != nil {
		return nil, err
	}
	defer release()
	retained, err := o.st.Checkpoints(ctx, sb.ID)
	if err != nil {
		return nil, err
	}
	if strings.HasPrefix(source.Ref, "live://") {
		// An imported publisher graph contains no receiver-local DIFF
		// versions. Never open its S/E pair to discover local keep edges.
		// Preserve the entire receiving set until a local capture supersedes
		// the root (or the owner is deleted). Inspection must still protect
		// separately retained local versions.
		if !inspect || len(retained) == 0 {
			return nil, nil
		}
		source = types.ResumeSource{}
	}
	if _, err := os.Lstat(dir); err != nil {
		if !os.IsNotExist(err) {
			return nil, err
		}
		// Legacy/recovered cleanup can have no local files. Inspection may
		// return an empty set only when neither the current nor any named root
		// needs this directory; a missing local S or E remains an error.
		if inspect {
			needsLocal := func(s types.ResumeSource) bool {
				return !s.Empty() && (!s.Valid() || !types.IsPortableRef(s.Ref) ||
					(s.Kind == types.ResumeSourceSnapshot && !types.IsPortableRef(s.SandboxRef)))
			}
			if needsLocal(source) {
				return nil, err
			}
			for _, capture := range retained {
				if needsLocal(capture.Source) {
					return nil, err
				}
			}
		}
		return nil, nil
	}
	args := []string{"checkpoint-cleanup", "--sandbox-id", sb.ID, "--path-id", sb.ID,
		"--base-root", nodepath.SandboxBaseRoot(o.cfg.Paths.BaseRoot), "--manifest-config", o.cfg.ManifestConfig}
	e := source.Ref
	if source.Kind == types.ResumeSourceSnapshot {
		e = source.SandboxRef
		args = append(args, "--restore", source.Ref)
	}
	args = append(args, "--from", e)
	pairs := make([]artifact.CheckpointSource, 0, len(retained))
	for _, capture := range retained {
		pair := artifact.CheckpointSource{SandboxRef: capture.Source.Ref}
		if capture.Source.Kind == types.ResumeSourceSnapshot {
			pair.SnapshotRef, pair.SandboxRef = capture.Source.Ref, capture.Source.SandboxRef
		}
		pairs = append(pairs, pair)
	}
	encoded, err := json.Marshal(pairs)
	if err != nil {
		return nil, err
	}
	// An explicit empty set is different from an omitted caller-owned set.
	args = append(args, "--retain", string(encoded))

	args = append(args, "--ref-location-parent", o.cfg.Checkpoint.Remote.RefLocationParent)
	if inspect {
		args = append(args, "--list-versions")
	}
	cmd := helperexec.CommandContext(ctx, o.executables.OrchestratorCtl(), args...)
	inheritSourceOperation(ctx, cmd)
	cmd.Env = append(os.Environ(), "MANIFEST_KEY="+sb.ManifestKey)
	var stderr, stdout bytes.Buffer
	cmd.Stderr = &stderr
	cmd.Stdout = &stdout
	if err := cmd.Run(); err != nil {
		var exitErr *exec.ExitError
		if !inspect && errors.As(err, &exitErr) && exitErr.ExitCode() == CheckpointMemoryReadersBusyExitCode {
			return nil, errCheckpointMemoryReadersBusy
		}
		return nil, fmt.Errorf("orch: checkpoint inspection/cleanup %s: %w: %s", sb.ID, err, stderr.String())
	}
	var refs []artifact.DiffCheckpointRef
	if inspect {
		if err := json.Unmarshal(stdout.Bytes(), &refs); err != nil {
			return nil, err
		}
	}
	return refs, nil
}
