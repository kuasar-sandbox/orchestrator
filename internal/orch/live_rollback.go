package orch

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"

	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
)

// A fresh Create has no saved root or current disks. Before handing off
// any FD, remember which of its aliases can create a new, private binding.
// The launch claim excludes deletion and another launch until rollback ends.
func trackLiveCreate(sb *types.Sandbox) (*types.LiveCreateReceivers, error) {
	dir := filepath.Join(sb.BaseDir, "checkpoint")
	store, err := holder.NewStore(dir)
	if err != nil {
		return nil, err
	}
	var info unix.Stat_t
	if err := unix.Lstat(dir, &info); err != nil {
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
	return &types.LiveCreateReceivers{Device: uint64(info.Dev), Inode: info.Ino, Aliases: aliases}, nil
}

// The receive helpers inherit the directory grant. A replacement conductor
// must wait for even an orphaned helper to finish before looking for records.
func (o *Orchestrator) receiveLiveCreate(ctx context.Context, sb *types.Sandbox, tmpl types.TemplateID) error {
	receivers, err := trackLiveCreate(sb)
	if err != nil {
		return err
	}
	unlock := o.lifecycle.Lock(sb.ID)
	guard, release, err := o.trySourceOperation(ctx, sb)
	unlock()
	if err != nil {
		return err
	}
	defer release()
	sb.Import.Create = receivers
	if err = o.st.SaveImport(ctx, sb); err != nil {
		sb.Import.Create = nil // No handoff occurred.
		return err
	}
	return o.receiveLive(guard, sb, tmpl)
}

func (o *Orchestrator) rollbackLiveCreate(ctx context.Context, sb *types.Sandbox) error {
	if sb.Import == nil || sb.Import.Create == nil || sb.Import.EverRan || !sb.ResumeSource.Empty() || sb.RunID != "" {
		return nil
	}
	for {
		unlock := o.lifecycle.Lock(sb.ID)
		guard, release, err := o.trySourceOperation(ctx, sb)
		unlock()
		if err == nil {
			defer release()
			return retireCreateReceivers(guard, sb)
		}
		if !errors.Is(err, errSourceOperationBusy) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(launchCleanupRetryMin):
		}
	}
}

// Workers have joined. No runner was assigned, so no current disk could
// depend on this launch. Reuse the SDK's per-object pins and deletion journal.
// Never cancel by endpoint, sandbox ID or a directory-wide empty keep set.
func retireCreateReceivers(ctx context.Context, sb *types.Sandbox) error {
	r := sb.Import.Create
	dir := filepath.Join(sb.BaseDir, "checkpoint")
	var info unix.Stat_t
	err := unix.Lstat(dir, &info)
	if errors.Is(err, os.ErrNotExist) || err == nil && (uint64(info.Dev) != r.Device || info.Ino != r.Inode) {
		return nil
	}
	if err != nil {
		return err
	}
	store, err := holder.NewStore(dir)
	if err != nil {
		return err
	}
	guard, err := artifact.LockCheckpointSources(ctx, dir)
	if err != nil {
		return err
	}
	ids, err := markCreateReceivers(store, r.Aliases)
	err = errors.Join(err, guard.Close())
	for _, id := range ids {
		err = errors.Join(err, store.ExecuteDeletion(ctx, id))
	}
	return err
}

func markCreateReceivers(store *holder.Store, aliases map[string]bool) ([]string, error) {
	_, bindings, err := store.Bindings()
	if err != nil {
		return nil, err
	}
	// FD handoff creates an independent binding per alias. Preserve the
	// entire binding if even one alias is outside this launch.
	owned := map[string]bool{}
	for name, b := range bindings {
		if _, seen := owned[b.ID]; !seen || !aliases[name] {
			owned[b.ID] = aliases[name]
		}
	}
	records, err := store.Records()
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, record := range records {
		if record.Deleted || record.Origin.Kind != "live" || !owned[record.Origin.Binding] {
			continue
		}
		if err := store.MarkDeleting(record.ID, false); err != nil {
			return ids, err
		}
		ids = append(ids, record.ID)
	}
	return ids, nil
}
