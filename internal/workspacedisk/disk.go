// Package workspacedisk resolves a tenant's Workspace disk selection to a
// complete sandboxer disk and a trusted, node-local location map.
package workspacedisk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/orchestrator/internal/difftemplate"
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"github.com/kuasar-sandbox/orchestrator/internal/manifestkey"
	"github.com/kuasar-sandbox/orchestrator/internal/migrationtoken"
	"github.com/kuasar-sandbox/orchestrator/internal/reflocation"
	"github.com/kuasar-sandbox/orchestrator/internal/strictjson"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
)

var (
	ErrSelection        = errors.New("invalid workspace disk")
	ErrUnauthorized     = errors.New("workspace disk source is not authorized")
	ErrDefaultNeedsSlot = errors.New("workspace default requires a template or a fixed target slot capacity")
)

type Options struct {
	// LiveSource is supplied only by node paths that can transfer a session.
	LiveSource                                         **livesource.Source
	APISecret, ManifestKey                             string
	ManifestConfig, RefLocationParent, DefaultTemplate string
}

// Storage fixes the customer key per operation; a conductor can serve multiple
// tenants concurrently and must never set MANIFEST_KEY in its own environment.
func Storage(cfgPath, manifestKeyText string) (*artifact.ProcessStorage, error) {
	return StorageContext(context.Background(), cfgPath, manifestKeyText)
}

// StorageContext resolves and binds an explicit tenant key once, independently
// of the ambient MANIFEST_KEY and the key in the shared storage configuration.
func StorageContext(ctx context.Context, cfgPath, manifestKeyText string) (*artifact.ProcessStorage, error) {
	cfg, err := rtconfig.LoadManifestConfig(cfgPath)
	if err != nil && !errors.Is(err, manifest.ErrConfigNotProvided) {
		return nil, err
	}
	key, err := manifestkey.Resolve(ctx, manifestKeyText)
	if err != nil {
		return nil, fmt.Errorf("workspace disk: resolve tenant manifest key: %w", err)
	}
	return artifact.NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
}

func AddLocation(loc rtconfig.RefLocations, parent, raw string) error {
	if raw == "" {
		return nil
	}
	if strings.HasPrefix(strings.ToLower(raw), "mkfs:") {
		_, err := rtconfig.ParseDiffTemplate(raw)
		return err
	}
	ref, err := manifest.ParseBaseRef(raw)
	if err != nil {
		return err
	}
	if ref.Location == "" {
		return nil
	}
	value, err := reflocation.Resolve(parent, ref.Location)
	if err != nil {
		return err
	}
	if prev, ok := loc[ref.Location]; ok && prev != value.Path {
		return errors.New("conflicting workspace location")
	}
	loc[ref.Location] = value.Path
	return nil
}

func Resolve(ctx context.Context, input json.RawMessage, o Options) (rtconfig.DiskV1, rtconfig.RefLocations, error) {
	d, locations, check, err := PlanContext(ctx, input, o)
	if err == nil && check {
		err = AuthorizeLayers(ctx, d, locations, o)
	}
	return d, locations, err
}

// Plan fixes the source and rejects unsafe paths before accepting an operation.
// Layer authentication can then run in the tenant worker before opening a VM.
func Plan(input json.RawMessage, o Options) (rtconfig.DiskV1, rtconfig.RefLocations, bool, error) {
	return PlanContext(context.Background(), input, o)
}

// PlanContext is Plan with cancellation when authenticating a migration token.
func PlanContext(ctx context.Context, input json.RawMessage, o Options) (rtconfig.DiskV1, rtconfig.RefLocations, bool, error) {
	var fields map[string]json.RawMessage
	if strictjson.Decode(input, &fields) != nil || fields == nil {
		return rtconfig.DiskV1{}, nil, false, ErrSelection
	}
	var disk rtconfig.DiskV1
	trusted := false
	switch {
	case len(fields) == 0:
		if o.DefaultTemplate == "" {
			return disk, nil, false, ErrDefaultNeedsSlot
		}
		template, err := difftemplate.Normalize(o.DefaultTemplate)
		if err != nil {
			return disk, nil, false, fmt.Errorf("%w: %v", ErrSelection, err)
		}
		disk = rtconfig.DiskV1{Kind: "disk", Version: 1, DiffTemplate: template}
		trusted = true
	case fields["migrationToken"] != nil:
		var token string
		if len(fields) != 1 || json.Unmarshal(fields["migrationToken"], &token) != nil || token == "" {
			return disk, nil, false, ErrSelection
		}
		var err error
		var source *livesource.Source
		disk, source, err = migrationtoken.OpenAnyWorkspace(ctx, migrationtoken.KeyMaterial{APISecret: o.APISecret, ManifestKey: o.ManifestKey}, token)
		if source != nil && o.LiveSource == nil {
			return disk, nil, false, ErrSelection
		}
		if o.LiveSource != nil {
			*o.LiveSource = source
		}
		if err != nil {
			return disk, nil, false, ErrUnauthorized
		}
		trusted = true
	default:
		if json.Unmarshal(input, &disk) != nil {
			return disk, nil, false, ErrSelection
		}
	}
	var err error
	disk, err = disk.NormalizeCreate()
	if err != nil {
		return rtconfig.DiskV1{}, nil, false, fmt.Errorf("%w: %v", ErrSelection, err)
	}
	locations := rtconfig.RefLocations{}
	for _, raw := range append([]string{disk.DiffTemplate, disk.Base}, disk.BaseFromRefs...) {
		if err := AddLocation(locations, o.RefLocationParent, raw); err != nil {
			return disk, nil, false, err
		}
	}
	if trusted {
		return disk, locations, false, nil
	}

	// Only the exact named external template already offered by this node is
	// public. Supporting more formats must not expand tenant file/Store access.
	// Built-in generation has no external source to authorize.
	if disk.DiffTemplate != "" {
		r, err := rtconfig.ParseDiffTemplate(disk.DiffTemplate)
		if err != nil {
			return disk, nil, false, ErrSelection
		}
		if r.Kind != rtconfig.DiffTemplateMkfs {
			configured, err := difftemplate.Normalize(o.DefaultTemplate)
			if err != nil || r.Ref.Location == "" || configured != disk.DiffTemplate {
				return disk, nil, false, ErrUnauthorized
			}
		}
	}
	for _, raw := range append([]string{disk.Base}, disk.BaseFromRefs...) {
		if raw == "" {
			continue
		}
		r, _ := manifest.ParseBaseRef(raw)
		if r.Scheme == manifest.RefSchemeLive || r.Scheme == manifest.RefSchemeFile && (r.Location == "" || r.DigestScheme != "manifest") {
			return disk, nil, false, ErrUnauthorized
		}
	}
	return disk, locations, disk.Base != "", nil
}

func OpenLayer(ctx context.Context, s *artifact.ProcessStorage, r manifest.Ref, dir string, loc rtconfig.RefLocations) (fetch.Stream, error) {
	if r.Scheme == manifest.RefSchemeLive {
		stream, _, err := s.OpenLive(ctx, r)
		return stream, err
	}
	if r.Scheme == manifest.RefSchemeManifest {
		if s.Fetcher() == nil {
			return nil, errors.New("manifest storage is not configured")
		}
		key, err := manifest.ParseKeyRef(r.Path)
		if err != nil {
			return nil, err
		}
		return s.Fetcher().OpenManifest(ctx, key)
	}
	path, err := loc.ResolveFile(r, dir)
	if err != nil {
		return nil, err
	}
	if !filepath.IsAbs(path) {
		return nil, errors.New("workspace file has no trusted directory")
	}
	return s.OpenFileWithLocations(ctx, path, r, loc)
}

func AuthorizeLayers(ctx context.Context, disk rtconfig.DiskV1, locations rtconfig.RefLocations, o Options) error {
	st, err := StorageContext(ctx, o.ManifestConfig, o.ManifestKey)
	if err != nil {
		return err
	}
	defer st.Close()
	for _, raw := range append([]string{disk.Base}, disk.BaseFromRefs...) {
		r, _ := manifest.ParseBaseRef(raw)
		if r.Scheme == manifest.RefSchemeLive || r.Scheme == manifest.RefSchemeFile && (r.Location == "" || r.DigestScheme != "manifest") {
			return ErrUnauthorized
		}
		layer, err := OpenLayer(ctx, st, r, "", locations)
		if err != nil {
			return ErrUnauthorized
		}
		if err := layer.Close(); err != nil {
			return err
		}
	}
	return nil
}
