package workspacedisk

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
)

// Run the receiver under the same tenant-scoped helper as ordinary disk
// operations. Closing this handle never terminates a ready independent holder.
func liveStorage(ctx context.Context, req Request, key string) (out Result, retErr error) {
	if req.SandboxID == "" || !filepath.IsAbs(req.SourceDir) || len(req.LiveRefs) == 0 {
		return out, ErrSelection
	}
	if req.Operation == "live-status" {
		if _, err := os.Stat(filepath.Join(req.SourceDir, ".holder")); os.IsNotExist(err) {
			out.LiveStatus = &artifact.LiveReadiness{NeedsSource: true}
			return out, nil
		} else if err != nil {
			return out, err
		}
	}
	s, err := StorageContext(ctx, req.ManifestConfig, key)
	if err != nil {
		return out, err
	}
	defer func() { retErr = errors.Join(retErr, s.Close()) }()
	if req.Operation == "live-status" {
		value, err := s.LiveCheckpointStatus(ctx, req.SourceDir, req.SandboxID, req.LiveRefs)
		out.LiveStatus = &value
		return out, err
	}
	if req.DataFD < 3 || !filepath.IsAbs(req.HolderExecutable) {
		return out, ErrSelection
	}
	file := os.NewFile(uintptr(req.DataFD), "live-input")
	if file == nil {
		return out, ErrSelection
	}
	defer file.Close()
	opts := artifact.LiveOptions{Directory: req.SourceDir, Owner: req.SandboxID, Mode: req.Mode, Executable: req.HolderExecutable, EnableCheckpoint: true, Refs: req.LiveRefs, RequiredRefs: req.LiveRefs,
		Inputs: []live.Input{{Source: req.Name, Endpoint: live.Endpoint{Network: "fd", FD: req.DataFD}}}, Files: map[int]*os.File{req.DataFD: file}}
	owner, err := s.NewLiveOwner(ctx, opts)
	if err != nil {
		return out, err
	}
	return out, owner.Close()
}
