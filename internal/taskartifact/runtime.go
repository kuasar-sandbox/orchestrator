package taskartifact

import (
	"context"
	"errors"
	"fmt"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/configsock"
	"github.com/kuasar-sandbox/orchestrator/internal/reflocation"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/restore"
)

var ErrSnapshotPairMismatch = errors.New("Snapshot E differs from the authenticated pair")

// CheckSnapshotRuntime checks an authenticated runtime annotation locally.
// Legacy snapshots without one require opening S and E in the tenant process.
// Launch preparation always checks the actual pair and captured runtime.
// MANIFEST_KEY must already be installed before calling it, just as for Prepare.
func CheckSnapshotRuntime(ctx context.Context, spec configsock.SnapshotRuntimeCheckRequest) error {
	if spec.Source.Kind != types.ResumeSourceSnapshot || !spec.Source.Valid() {
		return errors.New("snapshot runtime admission requires an exact S/E pair")
	}
	if root, err := manifest.ParseRef(spec.Source.Ref); err == nil && !root.Runtime.IsZero() {
		required := manifest.Ref{Scheme: manifest.RefSchemeFile, Path: root.Runtime.Basename, DigestScheme: "digest", Digest: root.Runtime.Digest}
		if _, err := restore.ResolveRuntimeBinding(ctx, spec.Runtime, required.String()); err != nil {
			return fmt.Errorf("snapshot runtime admission: %w", err)
		}
		return nil
	}
	rootBase, err := snapshotBaseRef(spec.Source.Ref)
	if err != nil {
		return err
	}
	if err := validateRootResolution(rootBase, spec.RelativeDir); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	manifestCfg, err := rtconfig.LoadManifestConfig(spec.ManifestConfig)
	if err != nil {
		if !errors.Is(err, manifest.ErrConfigNotProvided) {
			return fmt.Errorf("snapshot runtime admission: manifest config: %w", err)
		}
		manifestCfg = nil
	}
	locations := rtconfig.RefLocations{}
	for _, raw := range []string{rootBase, spec.Source.SandboxRef} {
		name, err := refLocationName(raw)
		if err != nil {
			return fmt.Errorf("snapshot runtime admission: source ref: %w", err)
		}
		if name == "" {
			continue
		}
		location, err := reflocation.Resolve(spec.RefLocationParent, name)
		if err != nil {
			return fmt.Errorf("snapshot runtime admission: source location: %w", err)
		}
		locations[name] = location.Path
	}
	reader, err := restore.NewSnapshotCfgReader(manifestCfg)
	if err != nil {
		return fmt.Errorf("snapshot runtime admission: initialize reader: %w", err)
	}
	document, readErr := reader.Read(ctx, spec.Source.Ref, restore.SnapshotCfgReadOptions{
		RefLocations: locations, RelativeDir: spec.RelativeDir,
	})
	closeErr := reader.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return fmt.Errorf("snapshot runtime admission: read S/E: %w", err)
	}
	paired, err := pairedSandboxIdentity(spec.Source.Ref, document.SandboxRef, spec.RelativeDir, locations)
	if err != nil {
		return err
	}
	if paired != spec.Source.SandboxRef {
		return ErrSnapshotPairMismatch
	}
	if _, err := restore.ResolveRuntimeBinding(ctx, spec.Runtime, document.Config.Boot.RuntimeRef); err != nil {
		return fmt.Errorf("snapshot runtime admission: %w", err)
	}
	return nil
}
