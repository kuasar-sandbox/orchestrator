package orch

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/config"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

func TestBuildStoreRegistration(t *testing.T) {
	cfg := &config.Config{ManifestConfig: filepath.Join(t.TempDir(), "manifest.yaml")}
	if err := os.WriteFile(cfg.ManifestConfig, []byte("store: {endpoint: /a.sock, targets: {a: /a.sock, b: /b.sock, alias: 'unix:///a.sock'}}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	maxBuilds := int64(4)
	cfg.Builder.Admission.Registration = &config.BuildAdmissionLimitConfig{MaxBuilds: &maxBuilds}
	o := testOrchCfg(t, cfg)
	ctx := t.Context()
	key, _, _ := allowlistedBuildIdentity(t, o)
	for _, names := range []string{"a,alias", "a,unknown", "/etc/other.yaml"} {
		_, err := o.RegisterBuild(ctx, key, api.RegisterSpec{Profile: types.ProfileBare, Resources: testBuildResources(), Builder: types.BuildOptions{ManifestConfig: names, WritePolicy: "any"}})
		if !errors.Is(err, api.ErrBadRequest) {
			t.Fatalf("accepted %q: %v", names, err)
		}
	}
	for _, opts := range []types.BuildOptions{{ManifestConfig: "b,a", WritePolicy: "any"}, {ManifestConfig: "a"}, {}} {
		b, err := o.RegisterBuild(ctx, key, api.RegisterSpec{Profile: types.ProfileBare, Resources: testBuildResources(), Builder: opts})
		if err != nil {
			t.Fatal(err)
		}
		stored, err := o.st.GetBuild(ctx, b.BuildID)
		if err != nil || stored == nil || stored.Builder.ManifestConfig != opts.ManifestConfig || stored.Builder.WritePolicy != opts.WritePolicy {
			t.Fatalf("not persisted: %+v: %v", opts, err)
		}
		o.pend[b.BuildID] = &pendingBuild{build: stored, runDir: t.TempDir(), baseDir: t.TempDir()}
	}
	for id, p := range o.pend {
		spec, _, found, err := o.BuildSpecFor(ctx, "build:"+id)
		if err != nil || !found {
			t.Fatalf("BuildSpecFor: %v", err)
		}
		if spec.Paths.ManifestConfig != cfg.ManifestConfig || spec.ManifestTargets != p.build.Builder.ManifestConfig || spec.WritePolicy != p.build.Builder.WritePolicy {
			t.Fatalf("incorrect selection for %s", id)
		}
	}
}

func TestBuildStoreResult(t *testing.T) {
	for _, tc := range []struct {
		names, policy, actual string
		valid                 bool
	}{
		{" a, b ", "", "a,b", true}, {"a, b", "all", "a,b", true},
		{"a, b", "any", "b", true}, {"a, b", "all", "a, b", false},
		{"", "", "", true}, {"", "", "a", false}, {"a,b", "", "a", false}, {"a,b", "all", "a,b", true},
		{"a,b,c", "any", "a,c", true}, {"a,b", "any", "b", true}, {"a,b", "any", "", false},
		{"a,b", "any", "b,a", false}, {"a,b", "any", "a,a", false}, {"a,b", "any", "a,c", false},
	} {
		if err := validatePublishedStores(types.BuildOptions{ManifestConfig: tc.names, WritePolicy: tc.policy}, tc.actual); (err == nil) != tc.valid {
			t.Errorf("%+v: %v", tc, err)
		}
	}
	id := types.TemplateID{Profile: types.ProfileBare, Kind: types.KindImg, Ref: "manifest://" + strings.Repeat("d", 64)}
	b := &types.Build{FromTemplate: id.String(), Builder: types.BuildOptions{ManifestConfig: "b"}}
	if _, handled, err := directImageBuildResult(b, false); err != nil || handled {
		t.Fatalf("selected store skipped: %v", err)
	}
}
