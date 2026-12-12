package orch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/checkpointcapture"
	"github.com/kuasar-sandbox/orchestrator/internal/helperexec"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/strictjson"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
)

// Keyless metadata recovery stays in process. Encrypted local recovery goes
// through the existing tenant-bound tool boundary, including after both the
// producer and Holder have exited.
func (o *Orchestrator) readConfiguredCapture(ctx context.Context, m store.RunPoolOwnership, attempt []string) (*artifact.CaptureRecord, error) {
	sb, err := o.st.Get(ctx, m.TaskID)
	if err != nil {
		return nil, err
	}
	if sb == nil || sb.InstanceID != m.RetirementInstanceID || sb.BaseDir != m.RetirementBaseDir {
		return nil, errors.New("capture tenant ownership changed")
	}
	if err = o.validateSandboxCleanupPaths(sb); err != nil {
		return nil, err
	}
	req := checkpointcapture.Request{Directory: filepath.Join(m.RetirementBaseDir, "checkpoint"), ManifestConfig: o.cfg.ManifestConfig, Producer: artifact.CurrentRun{SandboxID: m.TaskID, InstanceID: m.RetirementInstanceID, RunID: m.RunID}, CheckpointID: m.RetirementCheckpointID, Attempt: attempt}
	raw, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	cmd := helperexec.CommandContext(ctx, o.executables.OrchestratorCtl(), "checkpoint-capture")
	cmd.Env = append(os.Environ(), manifest.CustomerKeyEnv+"="+sb.ManifestKey)
	inheritSourceOperation(ctx, cmd)
	cmd.Stdin = bytes.NewReader(raw)
	output := &snapshotCheckOutput{limit: config.MaxPortableConfigBytes}
	stderr := &snapshotCheckOutput{limit: 4 << 10}
	cmd.Stdout, cmd.Stderr = output, stderr
	if err = cmd.Run(); err != nil || output.truncated || ctx.Err() != nil {
		return nil, errors.Join(fmt.Errorf("configured capture recovery unavailable: %s", stderr.String()), err, ctx.Err())
	}
	var record *artifact.CaptureRecord
	if err = strictjson.Decode(output.Bytes(), &record); err != nil {
		return nil, err
	}
	if record == nil || record.Producer.SandboxID != m.TaskID || record.Producer.InstanceID != m.RetirementInstanceID || record.Producer.RunID != m.RunID || record.CheckpointID != m.RetirementCheckpointID {
		return nil, errors.New("configured capture identity mismatch")
	}
	return record, nil
}
