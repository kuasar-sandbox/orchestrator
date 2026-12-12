// Package checkpointcapture runs exact capture recovery in a tenant-bound tool.
package checkpointcapture

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/strictjson"
	"github.com/kuasar-sandbox/orchestrator/internal/workspacedisk"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

// Request carries the exact attempt, never the tenant key.
type Request struct {
	Directory, ManifestConfig, CheckpointID string
	Producer                                artifact.CurrentRun
	Attempt                                 []string `json:",omitempty"`
}

func Serve(ctx context.Context, in io.Reader, out io.Writer) error {
	raw, err := io.ReadAll(io.LimitReader(in, config.MaxPortableConfigBytes+1))
	if err != nil {
		return err
	}
	var req Request
	if len(raw) > config.MaxPortableConfigBytes {
		return errors.New("capture recovery request too large")
	}
	if err := strictjson.Decode(raw, &req); err != nil {
		return err
	}
	if !filepath.IsAbs(req.Directory) || filepath.Clean(req.Directory) != req.Directory {
		return errors.New("invalid capture directory")
	}
	if err := req.Producer.Validate(); err != nil {
		return err
	}
	if err := sandboxfile.ValidateCheckpointID(req.CheckpointID); err != nil {
		return err
	}
	if len(req.Attempt) > 1 {
		return errors.New("ambiguous capture recovery attempt")
	}

	access, err := workspacedisk.StorageContext(ctx, req.ManifestConfig, os.Getenv(manifest.CustomerKeyEnv))
	if err != nil {
		return err
	}
	record, readErr := access.ReadCheckpointCapture(ctx, req.Directory, req.Producer, req.CheckpointID, req.Attempt...)
	if err = errors.Join(readErr, access.Close(), ctx.Err()); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(record)
}
