package workspacedisk

import (
	"context"
	"errors"
	"slices"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
)

// Catalog is frozen from the selected E, never the node's current runtime
// or the parent sandbox's current presentation.
type Catalog struct {
	Status  []workspace.FrozenStatus
	Runtime manifest.RuntimeIdentity
}

func (a *workspaceArchive) catalog(ctx context.Context, snapshot bool) (*Catalog, error) {
	entries := workspace.Captured(a.config)
	states, err := a.inventory(ctx, entries)
	if err != nil {
		return nil, err
	}
	c := &Catalog{}
	if snapshot {
		r, err := manifest.ParseBaseRef(a.config.Boot.Runtime)
		if err != nil || r.Scheme != manifest.RefSchemeFile || r.DigestScheme != "digest" {
			return nil, errors.New("frozen runtime missing")
		}
		c.Runtime = manifest.RuntimeIdentity{Basename: r.Path, Digest: r.Digest}
		if err = c.Runtime.Validate(); err != nil {
			return nil, err
		}
	}
	for _, e := range entries {
		i := slices.IndexFunc(states, func(s ctl.DiskState) bool { return s.Name == e.Name })
		if i < 0 {
			return nil, ErrSelection
		}
		state := "attached"
		if states[i].State == "unbound" {
			state = "unattached"
		}
		c.Status = append(c.Status, workspace.FrozenStatus{Name: e.Name, Mounts: e.Mounts, State: state, SizeBytes: states[i].SizeBytes})
	}
	return c, workspace.ValidateFrozen(c.Status)
}

// VerifyCatalog uses only the selected immutable E and its metadata. A V2
// credential must not add, hide, resize or reassign a captured device.
func VerifyCatalog(ctx context.Context, storage *artifact.ProcessStorage, root fetch.Stream, cfg *rtconfig.PortableSandboxConfig, dir string, loc rtconfig.RefLocations, parent string, want []workspace.FrozenStatus) error {
	a := workspaceArchive{storage: storage, root: root, config: cfg, dir: dir, locations: loc, parent: parent}
	c, err := a.catalog(ctx, false)
	if err != nil {
		return err
	}
	if !slices.EqualFunc(c.Status, want, func(x, y workspace.FrozenStatus) bool {
		return x.Name == y.Name && slices.Equal(x.Mounts, y.Mounts) && x.State == y.State && (y.SizeBytes == nil || x.SizeBytes != nil && *x.SizeBytes == *y.SizeBytes)
	}) {
		return errors.New("workspace: captured status differs from frozen declaration")
	}
	return nil
}
