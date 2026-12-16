package orch

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
)

// A fresh Create has no saved root or current disks. Before handing off
// any FD, remember which of its aliases can create a new, private binding.
// The launch claim excludes deletion and another launch until rollback ends.
type liveCreateReceivers struct {
	store   *holder.Store
	dir     os.FileInfo
	aliases map[string]bool
}

func trackLiveCreate(sb *types.Sandbox) (*liveCreateReceivers, error) {
	dir := filepath.Join(sb.BaseDir, "checkpoint")
	store, err := holder.NewStore(dir)
	if err != nil {
		return nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	_, prior, err := store.Bindings()
	if err != nil {
		return nil, err
	}
	aliases := make(map[string]bool)
	for _, in := range liveInputs(sb) {
		if _, exists := prior[in.alias]; !exists && in.dir == dir {
			aliases[in.alias] = true
		}
	}
	return &liveCreateReceivers{store, info, aliases}, nil
}

// Workers have joined. No runner was assigned, so no current disk could
// depend on this launch. Reuse the SDK's per-object pins and deletion journal.
// Never cancel by endpoint, sandbox ID or a directory-wide empty keep set.
func (r *liveCreateReceivers) rollback(ctx context.Context) error {
	dir := r.store.Directory
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) || err == nil && !os.SameFile(info, r.dir) {
		return nil
	}
	if err != nil {
		return err
	}
	guard, err := artifact.LockCheckpointSources(ctx, dir)
	if err != nil {
		return err
	}
	ids, err := r.mark()
	err = errors.Join(err, guard.Close())
	for _, id := range ids {
		err = errors.Join(err, r.store.ExecuteDeletion(ctx, id))
	}
	return err
}

func (r *liveCreateReceivers) mark() ([]string, error) {
	_, bindings, err := r.store.Bindings()
	if err != nil {
		return nil, err
	}
	// FD handoff creates an independent binding per alias. Preserve the
	// entire binding if even one alias is outside this launch.
	owned := map[string]bool{}
	for name, b := range bindings {
		if _, seen := owned[b.ID]; !seen || !r.aliases[name] {
			owned[b.ID] = r.aliases[name]
		}
	}
	records, err := r.store.Records()
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, record := range records {
		if record.Deleted || record.Origin.Kind != "live" || !owned[record.Origin.Binding] {
			continue
		}
		if err := r.store.MarkDeleting(record.ID, false); err != nil {
			return ids, err
		}
		ids = append(ids, record.ID)
	}
	return ids, nil
}
