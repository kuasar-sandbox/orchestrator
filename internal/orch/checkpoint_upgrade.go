package orch

import (
	"context"
	"fmt"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"os"
	"path/filepath"
	"sort"
)

// Matched upgrade also covers unmanaged old captures without resource leases.
func (o *Orchestrator) requireDrainedCheckpointUpgrade(ctx context.Context) error {
	dirs := map[string]bool{}
	add := func(base string) {
		if base != "" {
			dirs[filepath.Join(base, "checkpoint")] = true
		}
	}
	if err := o.st.RangeSandboxes(ctx, func(sb *types.Sandbox) error { add(sb.BaseDir); return nil }); err != nil {
		return err
	}
	owners, err := o.st.RunPoolOwnerships(ctx)
	if err != nil {
		return err
	}
	for _, m := range owners {
		add(m.RetirementBaseDir)
	}
	paths := make([]string, 0, len(dirs))
	for p := range dirs {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, dir := range paths {
		if _, err := os.Stat(dir); os.IsNotExist(err) {
			continue
		} else if err != nil {
			return err
		}
		records, err := memorycheckpoint.ListRecords(dir)
		if err != nil {
			return err
		}
		for _, r := range records {
			if err := memorycheckpoint.RequireLegacyDrained(r); err != nil {
				return fmt.Errorf("matched holder upgrade: %s/%s: %w", r.Producer.SandboxID, r.CheckpointID, err)
			}
		}
	}
	return nil
}
