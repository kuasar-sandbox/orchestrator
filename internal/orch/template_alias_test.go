package orch

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/config"
	"github.com/kuasar-sandbox/orchestrator/internal/sandboxcfg"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

// TestResolveTemplateAlias: a ready build's transient register id, its name, and its
// persist id all resolve to the persist id; unknown refs and other tenants do not.
func TestResolveTemplateAlias(t *testing.T) {
	o := testOrch(t)
	ctx := context.Background()
	mk := strings.Repeat("4", 64)
	apiSecret, apiKey := defaultTestCredentials(t, mk)
	persist := types.TemplateID{Profile: types.ProfileE2B, Kind: types.KindImg, Ref: "manifest://" + strings.Repeat("a", 64)}.String()
	b := &types.Build{
		BuildID: "b1", TemplateID: "transient-xyz", PersistID: persist,
		APISecret: apiSecret, ManifestKey: mk, Profile: types.ProfileE2B, Kind: types.KindImg,
		Status: types.BuildReady, Names: []string{"my-app", persist}, Aliases: []string{persist},
		CreatedUnix: 1,
	}
	if err := o.st.PutBuild(ctx, b); err != nil {
		t.Fatal(err)
	}

	for name, ref := range map[string]string{"transient": "transient-xyz", "name": "my-app", "persist": persist} {
		if got := o.resolveTemplateAlias(ctx, apiKey, ref); got != persist {
			t.Errorf("%s: resolveTemplateAlias(%q)=%q want %q", name, ref, got, persist)
		}
	}
	if got := o.resolveTemplateAlias(ctx, apiKey, "nope"); got != "" {
		t.Errorf(`unknown ref should be "", got %q`, got)
	}
	// a different tenant's key cannot resolve this build.
	other := mintTestAPIKey(t, strings.Repeat("05", 32))
	if got := o.resolveTemplateAlias(ctx, other, "my-app"); got != "" {
		t.Errorf(`wrong tenant should be "", got %q`, got)
	}
}

func TestCreateTemplateInputErrors(t *testing.T) {
	o := testOrch(t)
	ctx := context.Background()
	apiKey, manifestKey, _ := allowlistedBuildIdentity(t, o)
	persist := types.TemplateID{Profile: types.ProfileBare, Kind: types.KindImg, Ref: "manifest://" + strings.Repeat("a", 64)}.String()
	for _, test := range []struct {
		name, persist, manifestKey string
		status                     types.BuildState
	}{
		{"broken-alias", "not-a-template-id", manifestKey, types.BuildReady},
		{"empty-persist", "", manifestKey, types.BuildReady},
		{"foreign-alias", persist, strings.Repeat("6", 64), types.BuildReady},
		{"unfinished-alias", persist, manifestKey, types.BuildWaiting},
	} {
		build := &types.Build{
			BuildID: test.name, TemplateID: "transient-" + test.name, PersistID: test.persist,
			APISecret: deriveTestAPISecret(t, test.manifestKey), ManifestKey: test.manifestKey,
			Profile: types.ProfileBare, Kind: types.KindImg, Status: test.status, Names: []string{test.name},
		}
		if err := o.st.PutBuild(ctx, build); err != nil {
			t.Fatal(err)
		}
	}
	handler := api.New(o, "example.test", api.Resources{}, o.log).Handler()
	for _, test := range []struct {
		name, ref string
		status    int
	}{
		{"empty", "", http.StatusBadRequest},
		{"unknown alias", "missing-template", http.StatusBadRequest},
		{"invalid profile", "unknown-img-YQ", http.StatusBadRequest},
		{"invalid kind", "bare-unknown-YQ", http.StatusBadRequest},
		{"invalid ref", "bare-img-!", http.StatusBadRequest},
		{"other tenant", "foreign-alias", http.StatusBadRequest},
		{"unfinished build", "unfinished-alias", http.StatusBadRequest},
		{"corrupt stored ref", "broken-alias", http.StatusInternalServerError},
		{"missing stored ref", "empty-persist", http.StatusInternalServerError},
	} {
		t.Run(test.name, func(t *testing.T) {
			req := api.CreateReq{APIKey: apiKey, TemplateID: test.ref, TimeoutSec: 60}
			sb, err := o.Create(ctx, req)
			if sb != nil || err == nil || errors.Is(err, api.ErrBadRequest) != (test.status == http.StatusBadRequest) {
				t.Fatalf("Create(%q) = %+v, %v; want HTTP %d error classification", test.ref, sb, err, test.status)
			}
			body, err := json.Marshal(req)
			if err != nil {
				t.Fatal(err)
			}
			response := buildAssertionRequest(handler, apiKey, http.MethodPost, "/sandboxes", string(body), nil)
			if response.Code != test.status {
				t.Fatalf("POST /sandboxes = %d %s, want %d", response.Code, response.Body.String(), test.status)
			}
			if test.status == http.StatusInternalServerError && !strings.Contains(response.Body.String(), "internal error") {
				t.Fatalf("internal template error was exposed: %s", response.Body.String())
			}
		})
	}
	if err := o.st.RangeSandboxes(ctx, func(sb *types.Sandbox) error {
		t.Errorf("invalid template admitted sandbox %s", sb.ID)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestCreateTemplateLookupErrorRemainsInternal(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "node.db")
	o := testOrchCfgAt(t, &config.Config{}, dbPath)
	apiKey, _, _ := allowlistedBuildIdentity(t, o)
	// Break only Build lookup, leaving the credential lookup intact so the
	// real Create path reaches alias resolution before failing.
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("DROP TABLE builds"); err != nil {
		t.Fatal(err)
	}
	sb, err := o.Create(context.Background(), api.CreateReq{APIKey: apiKey, TemplateID: "my-app", TimeoutSec: 60})
	if sb != nil || err == nil || errors.Is(err, api.ErrBadRequest) || !strings.Contains(err.Error(), "store: builds by status") {
		t.Fatalf("Create lost the template lookup error: sandbox=%+v, err=%v", sb, err)
	}
	handler := api.New(o, "example.test", api.Resources{}, o.log).Handler()
	response := buildAssertionRequest(handler, apiKey, http.MethodPost, "/sandboxes", `{"templateID":"my-app","timeout":60}`, nil)
	if response.Code != http.StatusInternalServerError || !strings.Contains(response.Body.String(), "internal error") {
		t.Fatalf("POST /sandboxes = %d %s, want an internal error", response.Code, response.Body.String())
	}
}

func TestCreateReadyTemplateAliasHTTP(t *testing.T) {
	o, lifecycleCtx := newAsyncConnectTestOrchestrator(t, &config.Config{}, &countingLauncher{})
	ctx, cancel := context.WithCancel(lifecycleCtx)
	o.SetLifecycleContext(ctx)
	o.vs = &blockedCreateVS{entered: make(chan struct{}), gate: make(chan struct{})}
	defer func() {
		cancel()
		drainCtx, cancelDrain := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelDrain()
		if err := o.DrainLaunches(drainCtx); err != nil {
			t.Error(err)
		}
	}()
	apiKey, manifestKey, _ := allowlistedBuildIdentity(t, o)
	persist := types.TemplateID{Profile: types.ProfileBare, Kind: types.KindImg, Ref: "manifest://" + strings.Repeat("a", 64)}.String()
	build := &types.Build{
		BuildID: "ready", TemplateID: "transient-ready", PersistID: persist,
		APISecret: deriveTestAPISecret(t, manifestKey), ManifestKey: manifestKey,
		Profile: types.ProfileBare, Kind: types.KindImg, Status: types.BuildReady,
		Names: []string{"my-app"}, Aliases: []string{"stable"},
	}
	if err := o.st.PutBuild(ctx, build); err != nil {
		t.Fatal(err)
	}
	handler := api.New(o, "example.test", api.Resources{}, o.log).Handler()
	for _, ref := range []string{build.TemplateID, build.Names[0], build.Aliases[0], persist} {
		body, err := json.Marshal(api.CreateReq{TemplateID: ref, TimeoutSec: 60})
		if err != nil {
			t.Fatal(err)
		}
		response := buildAssertionRequest(handler, apiKey, http.MethodPost, "/sandboxes", string(body), nil)
		if response.Code != http.StatusCreated {
			t.Fatalf("Create %q = %d %s", ref, response.Code, response.Body.String())
		}
		var created struct {
			SandboxID  string `json:"sandboxID"`
			TemplateID string `json:"templateID"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &created); err != nil {
			t.Fatal(err)
		}
		stored, err := o.st.Get(ctx, created.SandboxID)
		if err != nil || stored == nil || stored.TemplateID != persist || created.TemplateID != persist {
			t.Fatalf("Create %q lost the canonical template: response=%+v stored=%+v err=%v", ref, created, stored, err)
		}
	}
}

func TestCanonicalTemplateIDCreatesAllArtifactKindsAfterBuildRetention(t *testing.T) {
	cfg := &config.Config{
		Paths: config.PathsConfig{
			RunRoot:  filepath.Join(t.TempDir(), "run"),
			BaseRoot: filepath.Join(t.TempDir(), "base"),
		},
		Sandbox: config.SandboxConfig{DeadTTL: "1h"},
		Builder: config.BuilderConfig{TerminalTTL: "1h"},
	}
	lc := &countingLauncher{}
	o, lifecycleCtx := newAsyncConnectTestOrchestrator(t, cfg, lc)
	blocked := &blockedCreateVS{entered: make(chan struct{}), gate: make(chan struct{})}
	o.vs = blocked
	manifestKey := strings.Repeat("d", 64)
	apiSecret, apiKey := defaultTestCredentials(t, manifestKey)
	if _, err := o.st.AddKeyPair(context.Background(), store.KeyPair{APISecret: apiSecret, ManifestKey: manifestKey}, "retention", 0, ""); err != nil {
		t.Fatal(err)
	}

	for index, kind := range []types.Kind{types.KindImg, types.KindSbx, types.KindSnp} {
		canonical := types.TemplateID{
			Profile: types.ProfileBare,
			Kind:    kind,
			Ref:     "manifest://" + strings.Repeat(string(rune('a'+index)), 64),
		}.String()
		build := &types.Build{
			BuildID:    "canonical-after-retention-" + string(rune('a'+index)),
			TemplateID: "transient-retention-" + string(rune('a'+index)), PersistID: canonical,
			APISecret: apiSecret, ManifestKey: manifestKey, Profile: types.ProfileBare, Kind: kind,
			Status: types.BuildReady, Names: []string{canonical}, Aliases: []string{canonical},
			Metadata:    map[string]string{sandboxcfg.NsNetwork: `{"hostname":"must-not-be-inherited"}`},
			CreatedUnix: 1, FinishedUnix: time.Now().Add(-2 * time.Hour).Unix(),
		}
		if err := o.st.PutBuild(context.Background(), build); err != nil {
			t.Fatal(err)
		}
		if err := o.reapTerminalHistory(context.Background(), time.Now()); err != nil {
			t.Fatal(err)
		}
		if retained, err := o.st.GetBuild(context.Background(), build.BuildID); err != nil || retained != nil {
			t.Fatalf("%s Build retained after TTL: %+v, %v", kind, retained, err)
		}

		created, err := o.Create(lifecycleCtx, api.CreateReq{
			APIKey: apiKey, TemplateID: canonical, TimeoutSec: 60,
			Metadata: map[string]string{"request-metadata": "kept"},
		})
		if err != nil || created == nil {
			t.Fatalf("Create %s canonical TemplateID after Build deletion = %+v, %v", kind, created, err)
		}
		wantMode, err := types.LaunchModeForTemplate(kind)
		if err != nil {
			t.Fatal(err)
		}
		if created.TemplateID != canonical || created.LaunchMode != wantMode || created.Metadata["request-metadata"] != "kept" {
			t.Fatalf("Create %s result = %+v", kind, created)
		}
		if _, inherited := created.Metadata[sandboxcfg.NsNetwork]; inherited {
			t.Fatalf("Create %s implicitly recovered IMG/Build metadata: %+v", kind, created.Metadata)
		}
	}

	// Release all asynchronous Create workers before the Store test cleanup.
	close(blocked.gate)
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelDrain()
	if err := o.DrainLaunches(drainCtx); err != nil {
		t.Fatal(err)
	}
}

func TestCanonicalFromTemplateSurvivesBuildRetention(t *testing.T) {
	o := testOrchCfg(t, &config.Config{
		Sandbox: config.SandboxConfig{DeadTTL: "1h"},
		Builder: config.BuilderConfig{TerminalTTL: "1h"},
	})
	ctx := context.Background()
	manifestKey := strings.Repeat("e", 64)
	apiSecret, apiKey := defaultTestCredentials(t, manifestKey)
	canonical := types.TemplateID{
		Profile: types.ProfileE2B,
		Kind:    types.KindSnp,
		Ref:     "manifest://" + strings.Repeat("f", 64),
	}.String()
	source := &types.Build{
		BuildID: "retained-from-template-source", TemplateID: "transient-retained-source", PersistID: canonical,
		APISecret: apiSecret, ManifestKey: manifestKey, Profile: types.ProfileE2B, Kind: types.KindSnp,
		Status: types.BuildReady, CreatedUnix: 1, FinishedUnix: time.Now().Add(-2 * time.Hour).Unix(),
	}
	if err := o.st.PutBuild(ctx, source); err != nil {
		t.Fatal(err)
	}
	if err := o.reapTerminalHistory(ctx, time.Now()); err != nil {
		t.Fatal(err)
	}
	if retained, err := o.st.GetBuild(ctx, source.BuildID); err != nil || retained != nil {
		t.Fatalf("source Build retained after TTL: %+v, %v", retained, err)
	}

	target := &types.Build{
		BuildID: "canonical-from-template-target", TemplateID: "transient-canonical-target",
		APISecret: apiSecret, ManifestKey: manifestKey, Profile: types.ProfileE2B,
		Resources: testBuildResources(), Status: types.BuildRegistered, CreatedUnix: time.Now().Unix(),
	}
	if err := o.st.PutBuild(ctx, target); err != nil {
		t.Fatal(err)
	}
	if err := o.TriggerBuild(ctx, apiKey, target.TemplateID, target.BuildID, api.TriggerSpec{
		FromTemplate: canonical,
		Steps:        []types.TemplateStep{{Type: "RUN", Args: []string{"echo", "retained"}}},
	}, api.BuildAuth{}); err != nil {
		t.Fatalf("TriggerBuild canonical fromTemplate after source retention: %v", err)
	}
	got, err := o.st.GetBuild(ctx, target.BuildID)
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || got.Status != types.BuildWaiting || got.FromTemplate != canonical || got.FromImage != "" {
		t.Fatalf("triggered Build = %+v", got)
	}
}
