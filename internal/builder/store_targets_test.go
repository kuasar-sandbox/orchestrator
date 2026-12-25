package builder

import (
	"os"
	"slices"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"gopkg.in/yaml.v3"
)

func selectBuildStores(t *testing.T, p *buildPipeline, a, b *publicationFixture, names, policy string) {
	t.Helper()
	if err := p.artifacts.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := *a.cfg
	cfg.Store.Targets = map[string]string{"a": a.cfg.Store.Endpoint, "b": b.cfg.Store.Endpoint}
	data, err := yaml.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(a.manifestPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	p.spec.ManifestTargets, p.spec.WritePolicy = names, policy
	if err = p.preparePublication(); err != nil {
		t.Fatal(err)
	}
}

func TestSelectedStoreReingestsExistingImage(t *testing.T) {
	a, b := newPublicationFixture(t), newPublicationFixture(t)
	ref := a.publishManifestImage(t)
	p := a.pipeline(t, "copy", ref, nil, false)
	selectBuildStores(t, p, a, b, "b", "")
	if len(publicationManifestRoots(t, b.storeRoot)) != 0 {
		t.Fatal("target already populated")
	}
	got, err := p.publishCurrentImageManifest()
	if err != nil || got != ref {
		t.Fatalf("copy ref %q, expected %q: %v", got, ref, err)
	}
	report := artifact.PublishReport{Refs: true, SandboxRefs: []string{ref}}
	if err := p.verifyStoreRefs("b", report); err != nil {
		t.Fatal(err)
	}
}

func TestSelectedStoreGraphRequiresOneCompleteDestination(t *testing.T) {
	a, b := newPublicationFixture(t), newPublicationFixture(t)
	ref := a.publishManifestImage(t)
	p := a.pipeline(t, "split", a.localImageRef, nil, false)
	selectBuildStores(t, p, a, b, "a,b", "any")
	if err := p.verifyStoreRefs("a", artifact.PublishReport{}); err == nil {
		t.Fatal("missing reference evidence")
	}
	// This remote parent exists only on a. Reject b even if the default
	// reader can serve the very same manifest successfully.
	w := p.artifacts.stores
	check := func(name string) error {
		return p.verifyStoreRefs(name, artifact.PublishReport{Refs: true, SandboxRefs: []string{ref}})
	}
	if err := w.RunOnStores(p.ctx, check); err != nil {
		t.Fatal(err)
	}
	if got := w.ActiveStores(); !slices.Equal(got, []string{"a"}) {
		t.Fatalf("survivors %v", got)
	}
	// Even after b catches up, it cannot take over the next stage.
	if got := b.publishManifestImage(t); got != ref {
		t.Fatalf("unexpected manifest %s", got)
	}
	if err := os.RemoveAll(a.storeRoot); err != nil {
		t.Fatal(err)
	}
	if err := w.RunOnStores(p.ctx, check); err == nil {
		t.Fatal("split success across two stores")
	}
}
