package orch

import (
	"context"
	"errors"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/buildcfg"
	clusterstate "github.com/kuasar-sandbox/orchestrator/internal/cluster"
	"github.com/kuasar-sandbox/orchestrator/internal/config"
	"github.com/kuasar-sandbox/orchestrator/internal/configresolve"
	"github.com/kuasar-sandbox/orchestrator/internal/configsock"
	"github.com/kuasar-sandbox/orchestrator/internal/routesync"
	"github.com/kuasar-sandbox/orchestrator/internal/sandboxcfg"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
)

func allowlistedBuildIdentity(t *testing.T, o *Orchestrator) (apiKey, manifestKey, fingerprint string) {
	t.Helper()
	manifestKey = strings.Repeat("5a", 32)
	_, apiKey = defaultTestCredentials(t, manifestKey)
	_, fingerprint, _, err := o.AddKeyPair(context.Background(), manifestKey, "", "test", 0, "")
	if err != nil {
		t.Fatal(err)
	}
	return apiKey, manifestKey, fingerprint
}

func clusterBuildRegisterCommand(t *testing.T, o *Orchestrator, buildID, fingerprint string) *routesync.Command {
	key, revision := clusterGroupFixture(t, o, fingerprint, "/test")
	return &routesync.Command{
		GroupAPIKey: key, ExpectedGroupVersion: revision,
		CmdID:                "register-" + buildID,
		Kind:                 routesync.CmdBuildRegister,
		BuildID:              buildID,
		TemplateRef:          "transient-" + buildID,
		Profile:              string(types.ProfileE2B),
		APISecretFingerprint: fingerprint,
		BuildResources:       routesync.BuildResourcesFromTypes(testBuildResources()),
		Config: map[string]string{
			clusterstate.ObjectMetadataKey: `{"group":"/test"}`,
		},
	}
}

func TestRegisterBuildPersistsBareProfile(t *testing.T) {
	o := testOrch(t)
	ctx := context.Background()
	apiKey, _, _ := allowlistedBuildIdentity(t, o)

	b, err := o.RegisterBuild(ctx, apiKey, api.RegisterSpec{
		Name: "bare-template", Tags: []string{"bare-tag"}, Profile: types.ProfileBare, Resources: testBuildResources(),
	})
	if err != nil {
		t.Fatalf("RegisterBuild: %v", err)
	}
	stored, err := o.st.GetBuild(ctx, b.BuildID)
	if err != nil || stored == nil || stored.Profile != types.ProfileBare {
		t.Fatalf("stored build = %+v, err=%v", stored, err)
	}
	if _, err := o.RegisterBuild(ctx, apiKey, api.RegisterSpec{}); !errors.Is(err, api.ErrBadRequest) {
		t.Fatalf("missing profile error = %v, want ErrBadRequest", err)
	}
}

func TestRegisterBuildHasNoSystemdQuotaEncodingGate(t *testing.T) {
	ctx := context.Background()

	t.Run("direct", func(t *testing.T) {
		o := testOrch(t)
		apiKey, _, _ := allowlistedBuildIdentity(t, o)
		_, err := o.RegisterBuild(ctx, apiKey, api.RegisterSpec{
			Profile: types.ProfileE2B,
			Resources: types.BuildResources{
				CPU: math.MaxInt64, Memory: 1 << 30,
			},
		})
		if err != nil {
			t.Fatalf("RegisterBuild rejected resources at removed systemd gate: %v", err)
		}
		usage, usageErr := o.st.BuildUsage(ctx)
		if usageErr != nil || usage.RegistrationBuilds != 1 {
			t.Fatalf("resource registration did not consume admission: %+v, %v", usage, usageErr)
		}
	})

	t.Run("cluster", func(t *testing.T) {
		o := testOrch(t)
		_, _, fingerprint := allowlistedBuildIdentity(t, o)
		cmd := clusterBuildRegisterCommand(t, o, "build-systemd-overflow", fingerprint)
		cmd.BuildResources.CPU = math.MaxInt64
		err := o.registerClusterBuild(ctx, cmd)
		if err != nil {
			t.Fatalf("registerClusterBuild rejected resources at removed systemd gate: %v", err)
		}
		stored, getErr := o.st.GetBuild(ctx, cmd.BuildID)
		if getErr != nil || stored == nil || stored.Resources.CPU != math.MaxInt64 {
			t.Fatalf("cluster Build resources changed = %+v, %v", stored, getErr)
		}
	})
}

func TestClusterBuildRegisterRejectsInvalidBuildID(t *testing.T) {
	o := testOrch(t)
	_, _, fingerprint := allowlistedBuildIdentity(t, o)
	for _, buildID := range []string{strings.Repeat("x", 49), "build/id"} {
		cmd := clusterBuildRegisterCommand(t, o, buildID, fingerprint)
		if err := o.registerClusterBuild(context.Background(), cmd); !errors.Is(err, api.ErrBadRequest) {
			t.Fatalf("registerClusterBuild(%q) error = %v, want ErrBadRequest", buildID, err)
		}
		if stored, err := o.st.GetBuild(context.Background(), buildID); err != nil || stored != nil {
			t.Fatalf("invalid cluster BuildID %q persisted = %+v, %v", buildID, stored, err)
		}
	}
}

func TestRegisterBuildDefersAutoTargetResourcesUntilTargetResolution(t *testing.T) {
	o := testOrch(t)
	apiKey, _, _ := allowlistedBuildIdentity(t, o)
	b, err := o.RegisterBuild(context.Background(), apiKey, api.RegisterSpec{
		Profile:   types.ProfileE2B,
		Resources: testBuildResources(),
		Metadata: map[string]string{
			sandboxcfg.NsResource: `{"allocatable":{"memory":"16GiB"}}`,
		},
	})
	if err != nil {
		t.Fatalf("RegisterBuild: %v", err)
	}
	if b.Kind != "" || b.Metadata[sandboxcfg.NsResource] != `{"allocatable":{"memory":"16GiB"}}` {
		t.Fatalf("registered unresolved target = %+v", b)
	}
	usage, usageErr := o.st.BuildUsage(context.Background())
	if usageErr != nil || usage.RegistrationBuilds != 1 {
		t.Fatalf("registered auto build usage = %+v, %v", usage, usageErr)
	}
}

func TestTopLevelSandboxBuildTargetRejectsTrafficConfiguration(t *testing.T) {
	o := testOrch(t)
	apiKey, _, _ := allowlistedBuildIdentity(t, o)
	topLevelSandbox := types.BuildTarget{Kind: types.BuildTargetSandbox}
	_, err := o.RegisterBuild(context.Background(), apiKey, api.RegisterSpec{
		Profile:   types.ProfileE2B,
		Resources: testBuildResources(),
		Metadata: map[string]string{
			sandboxcfg.NsTraffic: `{"max_inflight":{"total":1}}`,
		},
		Builder: types.BuildOptions{Target: &topLevelSandbox},
	})
	if !errors.Is(err, api.ErrBadRequest) || !strings.Contains(err.Error(), "memory=false") {
		t.Fatalf("RegisterBuild traffic error = %v, want top-level Sandbox E instance-only rejection", err)
	}
}

func TestBuildRegisterRejectsE2BLaunchOverrideBeforePersistence(t *testing.T) {
	ctx := context.Background()
	t.Run("direct", func(t *testing.T) {
		o := testOrch(t)
		apiKey, _, _ := allowlistedBuildIdentity(t, o)
		_, err := o.RegisterBuild(ctx, apiKey, api.RegisterSpec{
			Profile: types.ProfileE2B, Resources: testBuildResources(),
			Metadata: map[string]string{sandboxcfg.NsLaunch: "{\"exec\":\"/tenant\"}"},
			Builder: types.BuildOptions{Target: &types.BuildTarget{
				Kind: types.BuildTargetSandbox, Memory: true,
			}},
		})
		if !errors.Is(err, api.ErrBadRequest) || !strings.Contains(err.Error(), "e2b launch only permits systemd") {
			t.Fatalf("RegisterBuild launch error = %v, want e2b ownership rejection", err)
		}
		usage, usageErr := o.st.BuildUsage(ctx)
		if usageErr != nil || usage.RegistrationBuilds != 0 {
			t.Fatalf("invalid launch consumed registration admission: %+v, %v", usage, usageErr)
		}
	})

	t.Run("cluster", func(t *testing.T) {
		o := testOrch(t)
		_, _, fingerprint := allowlistedBuildIdentity(t, o)
		cmd := clusterBuildRegisterCommand(t, o, "build-e2b-launch", fingerprint)
		cmd.Config[sandboxcfg.NsLaunch] = "{\"exec\":\"/tenant\"}"
		err := o.registerClusterBuild(ctx, cmd)
		if !errors.Is(err, api.ErrBadRequest) || !strings.Contains(err.Error(), "e2b launch only permits systemd") {
			t.Fatalf("registerClusterBuild launch error = %v, want e2b ownership rejection", err)
		}
		stored, getErr := o.st.GetBuild(ctx, cmd.BuildID)
		if getErr != nil || stored != nil {
			t.Fatalf("invalid cluster launch persisted = %+v, %v", stored, getErr)
		}
	})
}

func TestSourceBuildDefersTargetResourcesUntilPortableCapacityArrives(t *testing.T) {
	cacheSize, bandwidth := "128MiB", "10MiB"
	pps := uint64(1000)
	policy := sandboxcfg.NodeResourcePolicy{
		Capacity: sandboxcfg.NodeCapacityPolicy{CPU: 2, Memory: "2GiB"},
		DiffCOW:  &sandboxcfg.DiffCOWPatch{CacheSize: &cacheSize},
		Network:  &sandboxcfg.NetworkQoSPatch{Bandwidth: &bandwidth, PPS: &pps},
	}
	policy.ApplyDefaults()
	o := testOrchCfg(t, &config.Config{
		Sandbox: config.SandboxConfig{Resources: configresolve.PublicSandboxResources(policy)},
	})
	b := &types.Build{
		Resources: testBuildResources(),
		Metadata: map[string]string{
			sandboxcfg.NsResource: `{"startup":{"memory":"4GiB"},"diff_cow":{"cache_size":"64MiB"},"network":{"bandwidth":"20MiB","pps":0}}`,
		},
		Builder: types.BuildOptions{Target: &types.BuildTarget{Kind: types.BuildTargetSandbox}},
	}

	spec, execution, unresolved, err := o.resolveBuildRequestInputs(b, true)
	if err != nil {
		t.Fatalf("resolveBuildRequestInputs rejected request before source capacity arrived: %v", err)
	}
	if unresolved.Capacity.CPU != 0 || unresolved.Capacity.Memory != "" || unresolved.Startup != nil {
		t.Fatalf("source target resources resolved against node defaults: %+v", unresolved)
	}
	if execution.DiffCOW != (rtconfig.DiffCOWConfig{CacheSize: "128MiB", MaxDirtySize: "0"}) ||
		unresolved.DiffCOW != (rtconfig.DiffCOWConfig{}) {
		t.Fatalf("execution/target DiffCOW = %+v/%+v", execution.DiffCOW, unresolved.DiffCOW)
	}

	if execution.Network.Bandwidth != "10MiB" || execution.Network.PPS == nil || *execution.Network.PPS != 1000 ||
		unresolved.Network != (rtconfig.NetworkQoSConfig{}) {
		t.Fatalf("execution/target network = %+v/%+v", execution.Network, unresolved.Network)
	}

	resolved, err := o.resolveBuildTargetResources(spec, &configsock.ArtifactCapacity{
		CPU: 4, Memory: "8GiB", AllocatableCPU: 4, AllocatableMemory: "8GiB",
	})
	if err != nil {
		t.Fatalf("resolveBuildTargetResources with source capacity: %v", err)
	}
	if resolved.Capacity.CPU != 4 || resolved.Capacity.Memory != "8GiB" ||
		resolved.DiffCOW != (rtconfig.DiffCOWConfig{CacheSize: "64MiB", MaxDirtySize: "0"}) ||
		resolved.Allocatable.CPU != 4 || resolved.Allocatable.Memory != "8GiB" ||
		resolved.Startup == nil || resolved.Startup.Memory != "4GiB" {
		t.Fatalf("resolved source target resources = %+v", resolved)
	}

	if resolved.Network.Bandwidth != "20MiB" || resolved.Network.PPS == nil || *resolved.Network.PPS != 0 {
		t.Fatalf("target network did not independently overlay node policy: %+v", resolved.Network)
	}

	disabled := false
	lowered, err := sandboxcfg.ParseSpec(map[string]string{
		sandboxcfg.NsResource: `{"allocatable":{"memory":"4GiB"}}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	resolved, err = o.resolveBuildTargetResources(lowered, &configsock.ArtifactCapacity{
		CPU: 4, Memory: "8GiB", AllocatableCPU: 4, AllocatableMemory: "8GiB",
		DeflateOnOOM: &disabled,
	})
	if err != nil {
		t.Fatalf("lower allocatable with inherited deflate=false: %v", err)
	}
	if resolved.Allocatable.Memory != "4GiB" || resolved.Allocatable.DeflateOnOOM == nil ||
		!*resolved.Allocatable.DeflateOnOOM {
		t.Fatalf("registration allocation did not supersede incompatible source deflate flag: %+v", resolved.Allocatable)
	}
}

func TestDirectBuildRegisterRejectsClusterSystemMetadata(t *testing.T) {
	o := testOrch(t)
	apiKey, _, _ := allowlistedBuildIdentity(t, o)
	_, err := o.RegisterBuild(context.Background(), apiKey, api.RegisterSpec{
		Profile:   types.ProfileE2B,
		Resources: types.BuildResources{CPU: 1000, Memory: 1 << 30},
		Metadata: map[string]string{
			clusterstate.ObjectMetadataKey: `{"group":"tenant-injected"}`,
		},
	})
	if !errors.Is(err, api.ErrBadRequest) || !strings.Contains(err.Error(), "node-managed cluster context") {
		t.Fatalf("RegisterBuild error = %v, want node-managed ErrBadRequest", err)
	}
}

func TestTriggerBareBuildRejectsCommandsAndQueuesImage(t *testing.T) {
	o := testOrch(t)
	ctx := context.Background()
	apiKey, _, _ := allowlistedBuildIdentity(t, o)
	b, err := o.RegisterBuild(ctx, apiKey, api.RegisterSpec{Profile: types.ProfileBare, Resources: testBuildResources()})
	if err != nil {
		t.Fatal(err)
	}

	for name, spec := range map[string]api.TriggerSpec{
		"start": {FromImage: "registry.test/base:latest", StartCmd: "serve"},
		"ready": {FromImage: "registry.test/base:latest", ReadyCmd: "check"},
	} {
		t.Run(name, func(t *testing.T) {
			if err := o.TriggerBuild(ctx, apiKey, b.TemplateID, b.BuildID, spec, api.BuildAuth{}); !errors.Is(err, api.ErrBadRequest) {
				t.Fatalf("TriggerBuild error = %v, want ErrBadRequest", err)
			}
		})
	}
	if err := o.TriggerBuild(ctx, apiKey, b.TemplateID, b.BuildID,
		api.TriggerSpec{FromImage: "registry.test/base:latest"}, api.BuildAuth{}); err != nil {
		t.Fatalf("TriggerBuild image-only: %v", err)
	}
	stored, err := o.st.GetBuild(ctx, b.BuildID)
	if err != nil || stored == nil || stored.Profile != types.ProfileBare || stored.Kind != "" || stored.Status != types.BuildWaiting {
		t.Fatalf("queued bare build = %+v, err=%v", stored, err)
	}
}

func TestBuildSpecCarriesBareProfileNetwork(t *testing.T) {
	cfg := &config.Config{}
	cfg.Sandbox.Network.E2B.Nexthop = "169.254.0.22"
	cfg.Sandbox.Network.Bare.Nexthop = "169.254.1.0"
	cfg.MMDS.Enabled = true
	cfg.Checkpoint.Mode = config.CheckpointBundle
	cfg.Checkpoint.Remote = config.CheckpointRemoteConfig{
		RefLocationParent: "file:///mnt/shared/checkpoints",
		Manifest:          true,
	}
	o := testOrchCfg(t, cfg)
	b := &types.Build{BuildID: "build-bare", Profile: types.ProfileBare}
	runDir, baseDir := t.TempDir(), t.TempDir()
	o.pend[b.BuildID] = &pendingBuild{
		build: b, runDir: runDir, baseDir: baseDir,
		network: sandboxcfg.NetworkSpec{
			InnerIP: "169.254.1.1/31",
			Nexthop: "169.254.1.0",
		},
	}

	spec, _, found, err := o.BuildSpecFor(context.Background(), "build:"+b.BuildID)
	if err != nil || !found {
		t.Fatalf("BuildSpecFor: found=%t err=%v", found, err)
	}
	if spec.Profile != string(types.ProfileBare) || spec.Net.InnerIP != "169.254.1.1/31" || spec.Net.Nexthop != "169.254.1.0" {
		t.Fatalf("bare BuildSpec profile/network = %q %+v", spec.Profile, spec.Net)
	}
	if spec.CheckpointMode != config.CheckpointBundle {
		t.Fatalf("BuildSpec checkpoint mode = %q, want bundle", spec.CheckpointMode)
	}
	if spec.CheckpointRefLocationParent != cfg.Checkpoint.Remote.RefLocationParent || !spec.CheckpointRemoteManifest {
		t.Fatalf("BuildSpec publication policy = parent %q manifest=%t", spec.CheckpointRefLocationParent, spec.CheckpointRemoteManifest)
	}
	if spec.MMDSEnabled || spec.EnvdToken != "" {
		t.Fatalf("bare BuildSpec exposed e2b template controls: mmds=%t envd_token=%q", spec.MMDSEnabled, spec.EnvdToken)
	}
}

func TestRegisterClusterBuildRequiresAndPersistsProfile(t *testing.T) {
	o := testOrch(t)
	ctx := context.Background()
	_, _, fingerprint := allowlistedBuildIdentity(t, o)

	missing := &routesync.Command{BuildID: "missing-profile", TemplateRef: "transient-missing", APISecretFingerprint: fingerprint}
	if err := o.registerClusterBuild(ctx, missing); err == nil {
		t.Fatal("build_register without profile was accepted")
	}
	key, revision := clusterGroupFixture(t, o, fingerprint, "/test")
	cmd := &routesync.Command{
		GroupAPIKey: key, ExpectedGroupVersion: revision,
		BuildID: "bare-cluster-build", TemplateRef: "transient-bare",
		Profile: string(types.ProfileBare), APISecretFingerprint: fingerprint,
		BuildResources: routesync.BuildResourcesFromTypes(testBuildResources()),
		Config: map[string]string{
			// Resource projection requires an explicit Sandbox for bare builds.
			buildcfg.NsBuilder:             `{"target":{"kind":"sandbox","memory":false}}`,
			sandboxcfg.NsResource:          ` { "capacity" : { "memory" : "8GiB" }, "allocatable" : { "memory" : "512MiB" } } `,
			clusterstate.ObjectMetadataKey: `{"group":"/test"}`,
		},
	}
	missingCredential := *cmd
	missingCredential.BuildID = "missing-cluster-credential"
	missingCredential.TemplateRef = "transient-missing-credential"
	missingCredential.APISecretFingerprint = strings.Repeat("f", 64)
	if err := o.registerClusterBuild(ctx, &missingCredential); err == nil {
		t.Fatal("build_register accepted a missing credential pair")
	} else if status, _ := clusterCommandRejection(err); status != http.StatusForbidden {
		t.Fatalf("missing credential rejection status = %d, want 403", status)
	}
	if stored, err := o.st.GetBuild(ctx, missingCredential.BuildID); err != nil || stored != nil {
		t.Fatalf("missing credential rejection stored build = %+v, err=%v", stored, err)
	}
	if err := o.registerClusterBuild(ctx, cmd); err != nil {
		t.Fatalf("registerClusterBuild: %v", err)
	}
	stored, err := o.st.GetBuild(ctx, cmd.BuildID)
	if err != nil || stored == nil || stored.Profile != types.ProfileBare {
		t.Fatalf("cluster build = %+v, err=%v", stored, err)
	}
	if got, want := stored.Metadata[sandboxcfg.NsResource], `{"capacity":{"memory":"8GiB"},"allocatable":{"memory":"512MiB"}}`; got != want {
		t.Fatalf("cluster build resource = %s, want %s", got, want)
	}
	if stored.ClusterGroup != "/test" {
		t.Fatalf("durable cluster group = %q", stored.ClusterGroup)
	}
	if _, leaked := stored.Metadata[clusterstate.ObjectMetadataKey]; leaked {
		t.Fatalf("cluster ownership leaked into portable template metadata: %+v", stored.Metadata)
	}
	if stored.RegistryAuth != "" || stored.RegistrationRegistryAuth != testGroupRegistryAuth || stored.RegistrationImageRepo != "registry.test/repo" {
		t.Fatalf("cluster registry auth was not encrypted/restored with the durable Build")
	}
	o.clusterBuildMu.Lock()
	delete(o.clusterBuilds, cmd.BuildID) // simulate controller restart
	o.clusterBuildMu.Unlock()
	if auth, cluster := o.clusterBuildCreds(stored); !cluster || auth != testGroupRegistryAuth {
		t.Fatalf("durable cluster credentials after restart = cluster %v auth %q", cluster, auth)
	}
	// A lost ACK may be retried after operator policy has tightened below this
	// already accepted Build. The retry must return the durable result rather
	// than reinterpret the existing Build as a new execution admission.
	originalExecution := o.cfg.Builder.Admission.Execution
	tinyCPU := config.CPUCores("0.001")
	tinyMemory := "1B"
	o.cfg.Builder.Admission.Execution = &config.BuildAdmissionLimitConfig{
		Resources: config.BuildAdmissionResourcesConfig{CPU: &tinyCPU, Memory: &tinyMemory},
	}
	if err := o.registerClusterBuild(ctx, cmd); err != nil {
		t.Fatalf("idempotent build_register replay after policy tightening: %v", err)
	}
	o.cfg.Builder.Admission.Execution = originalExecution
	conflict := *cmd
	conflict.Profile = string(types.ProfileE2B)
	if err := o.registerClusterBuild(ctx, &conflict); err == nil {
		t.Fatal("build_register changed an existing build profile")
	} else if status, _ := clusterCommandRejection(err); status != http.StatusConflict {
		t.Fatalf("immutable conflict status = %d, want 409", status)
	}
	stored, err = o.st.GetBuild(ctx, cmd.BuildID)
	if err != nil || stored == nil || stored.Profile != types.ProfileBare || stored.Status != types.BuildRegistered {
		t.Fatalf("conflicting replay changed build = %+v, err=%v", stored, err)
	}
	credentialConflict := *cmd
	credentialConflict.RegistryAuth = `{"auths":{"registry.test":{"auth":"other"}}}`
	if err := o.registerClusterBuild(ctx, &credentialConflict); err == nil {
		t.Fatal("build_register changed immutable registration credentials")
	}

	invalid := &routesync.Command{
		GroupAPIKey: key, ExpectedGroupVersion: revision,
		BuildID: "invalid-cluster-resource", TemplateRef: "transient-invalid",
		Profile: string(types.ProfileBare), APISecretFingerprint: fingerprint,
		BuildResources: routesync.BuildResourcesFromTypes(testBuildResources()),
		Config: map[string]string{
			sandboxcfg.NsResource:          `{"control":{}}`,
			clusterstate.ObjectMetadataKey: `{"group":"/test"}`,
		},
	}
	if err := o.registerClusterBuild(ctx, invalid); !errors.Is(err, api.ErrBadRequest) || !strings.Contains(err.Error(), "node-managed") {
		t.Fatalf("invalid cluster resource error = %v", err)
	}
	if stored, err := o.st.GetBuild(ctx, invalid.BuildID); err != nil || stored != nil {
		t.Fatalf("invalid cluster build stored = %+v, err=%v", stored, err)
	}

	duplicateAuthority := *cmd
	duplicateAuthority.BuildID = "duplicate-build-resource-authority"
	duplicateAuthority.TemplateRef = "transient-duplicate-authority"
	duplicateAuthority.Config = make(map[string]string, len(cmd.Config)+1)
	for key, value := range cmd.Config {
		duplicateAuthority.Config[key] = value
	}
	duplicateAuthority.Config[buildcfg.NsBuilder] = `{"resources":{"cpu":2,"memory":"2GiB"}}`
	if err := o.registerClusterBuild(ctx, &duplicateAuthority); !errors.Is(err, api.ErrBadRequest) ||
		!strings.Contains(err.Error(), "must be normalized into build_resources") {
		t.Fatalf("duplicate Build resource authority error = %v", err)
	}

	malformedBuilder := *cmd
	malformedBuilder.CmdID = "malformed-builder-config"
	malformedBuilder.Kind = routesync.CmdBuildRegister
	malformedBuilder.BuildID = "malformed-builder-config"
	malformedBuilder.TemplateRef = "transient-malformed-builder"
	malformedBuilder.Config = make(map[string]string, len(cmd.Config)+1)
	for key, value := range cmd.Config {
		malformedBuilder.Config[key] = value
	}
	malformedBuilder.Config[buildcfg.NsBuilder] = `{"resources":null}`
	if ack := o.HandleCommand(ctx, &malformedBuilder); ack.Status != routesync.AckRejected || ack.HTTPStatus != http.StatusBadRequest {
		t.Fatalf("malformed builder config ack = %+v, want definitive 400", ack)
	}
	if stored, err := o.st.GetBuild(ctx, malformedBuilder.BuildID); err != nil || stored != nil {
		t.Fatalf("malformed builder config stored build = %+v, err=%v", stored, err)
	}
}

func TestClusterBuildRegisterPersistsConfidentialInstanceConfig(t *testing.T) {
	o := testOrch(t)
	ctx := context.Background()
	_, _, fingerprint := allowlistedBuildIdentity(t, o)
	cmd := clusterBuildRegisterCommand(t, o, "cluster-instance-config", fingerprint)
	cmd.Config[buildcfg.NsBuilder] = `{"target":{"kind":"sandbox","memory":true}}`
	cmd.Config[sandboxcfg.NsNetwork] = `{"hostname":"cluster-build"}`
	cmd.BuildEnv = map[string]string{"BUILD_NAME": "cluster-build"}
	cmd.BuildSecure = true
	cmd.BuildCredentials = &sandboxcfg.Credentials{
		ServiceSecret: strings.Repeat("a", 64), EnvdAccessToken: "cluster-envd",
		TrafficAccessToken: "cluster-traffic",
	}

	if err := o.registerClusterBuild(ctx, cmd); err != nil {
		t.Fatalf("registerClusterBuild: %v", err)
	}
	stored, err := o.st.GetBuild(ctx, cmd.BuildID)
	if err != nil {
		t.Fatal(err)
	}
	if stored == nil || stored.Env["BUILD_NAME"] != "cluster-build" || !stored.Secure ||
		stored.ServiceSecret != cmd.BuildCredentials.ServiceSecret ||
		stored.EnvdAccessToken != cmd.BuildCredentials.EnvdAccessToken ||
		stored.TrafficAccessToken != cmd.BuildCredentials.TrafficAccessToken ||
		stored.Metadata[sandboxcfg.NsNetwork] != `{"hostname":"cluster-build"}` {
		t.Fatalf("stored cluster instance config = %+v", stored)
	}
	if _, present := stored.Metadata[sandboxcfg.NsCredentials]; present {
		t.Fatalf("confidential credentials leaked into portable metadata: %+v", stored.Metadata)
	}
	if err := o.registerClusterBuild(ctx, cmd); err != nil {
		t.Fatalf("exact registration replay: %v", err)
	}

	for name, mutate := range map[string]func(*routesync.Command){
		"environment": func(candidate *routesync.Command) {
			candidate.BuildEnv = map[string]string{"BUILD_NAME": "changed"}
		},
		"secure": func(candidate *routesync.Command) { candidate.BuildSecure = false },
		"credentials": func(candidate *routesync.Command) {
			changed := *candidate.BuildCredentials
			changed.EnvdAccessToken = "changed-envd"
			candidate.BuildCredentials = &changed
		},
	} {
		t.Run(name, func(t *testing.T) {
			candidate := *cmd
			mutate(&candidate)
			if err := o.registerClusterBuild(ctx, &candidate); err == nil {
				t.Fatal("changed immutable registration was accepted")
			} else if status, _ := clusterCommandRejection(err); status != http.StatusConflict {
				t.Fatalf("immutable conflict status = %d, want 409: %v", status, err)
			}
		})
	}

	embedded := *cmd
	embedded.BuildID = "cluster-embedded-credentials"
	embedded.TemplateRef = "transient-cluster-embedded-credentials"
	embedded.BuildCredentials = nil
	embedded.Config = cloneStringMap(cmd.Config)
	embedded.Config[sandboxcfg.NsCredentials] = `{"service_secret":"` + strings.Repeat("b", 64) + `"}`
	if err := o.registerClusterBuild(ctx, &embedded); !errors.Is(err, api.ErrBadRequest) ||
		!strings.Contains(err.Error(), "confidential command envelope") {
		t.Fatalf("metadata credentials error = %v, want confidential-envelope rejection", err)
	}
}

func TestClusterBuildRegisterExactReplayUsesDurableCredential(t *testing.T) {
	o := testOrchCfg(t, &config.Config{Builder: config.BuilderConfig{
		Referer: config.BuilderRefererConfig{Enabled: true},
	}})
	ctx := context.Background()
	buildEvents, cancelBuildEvents := o.SubscribeBuilds()
	defer cancelBuildEvents()
	_, _, fingerprint := allowlistedBuildIdentity(t, o)
	cmd := clusterBuildRegisterCommand(t, o, "durable-credential-replay", fingerprint)
	cmd.Config[buildcfg.NsBuilder] = `{"referer":{"enabled":true}}`
	cmd.Config[sandboxcfg.NsResource] = `{"allocatable":{"memory":"1GiB"}}`
	if ack := o.HandleCommand(ctx, cmd); ack.Status != routesync.AckAccepted {
		t.Fatalf("initial BuildRegister ack = %+v", ack)
	}
	select {
	case event := <-buildEvents:
		if event.BuildID != cmd.BuildID || event.State != string(types.BuildRegistered) {
			t.Fatalf("initial BuildEvent = %+v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("initial registered event was not published")
	}
	if err := o.dropClusterKey(ctx, fingerprint); err != nil {
		t.Fatal(err)
	}
	o.cfg.Builder.Referer.Enabled = false
	allocatableMemory := "256MiB"
	o.cfg.Sandbox.Resources = configresolve.PublicSandboxResources(sandboxcfg.NodeResourcePolicy{
		Capacity:    sandboxcfg.NodeCapacityPolicy{CPU: 1, Memory: "512MiB"},
		Allocatable: sandboxcfg.NodeAllocatablePolicy{Memory: &allocatableMemory},
		Overhead:    sandboxcfg.NodeOverheadPolicy{Memory: "32MiB"},
	})

	// A lost ACK replay remains accepted from the durable Build identity even
	// after credential, Builder, and phase-Sandbox policies have changed.
	if ack := o.HandleCommand(ctx, cmd); ack.Status != routesync.AckAccepted {
		t.Fatalf("exact replay after key withdrawal ack = %+v", ack)
	}
	usage, err := o.st.BuildUsage(ctx)
	if err != nil || usage.RegistrationBuilds != 1 {
		t.Fatalf("replay registration usage = %+v, err=%v", usage, err)
	}

	mismatch := *cmd
	mismatch.CmdID = "register-mismatched-fingerprint"
	mismatch.APISecretFingerprint = strings.Repeat("f", 64)
	if mismatch.APISecretFingerprint == fingerprint {
		mismatch.APISecretFingerprint = strings.Repeat("e", 64)
	}
	ack := o.HandleCommand(ctx, &mismatch)
	if ack.Status != routesync.AckRejected || ack.HTTPStatus != http.StatusConflict {
		t.Fatalf("credential-mismatched replay ack = %+v, want 409", ack)
	}
}

func TestClusterBuildRegisterTerminalReplayRepublishesDurableState(t *testing.T) {
	for _, tc := range []struct {
		name       string
		state      types.BuildState
		templateID string
		reason     string
	}{
		{name: "ready", state: types.BuildReady, templateID: "e2b:img:manifest://ready"},
		{name: "error", state: types.BuildError, reason: "registration expired"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := testOrchCfg(t, mmdsFeatureConfig())
			ctx := context.Background()
			buildEvents, cancelBuildEvents := o.SubscribeBuilds()
			defer cancelBuildEvents()
			_, _, fingerprint := allowlistedBuildIdentity(t, o)
			cmd := clusterBuildRegisterCommand(t, o, "terminal-replay-"+tc.name, fingerprint)
			cmd.Config[sandboxcfg.NsMMDS] = `{"routes":[{"path":"/identity","data":"registered"}]}`
			if ack := o.HandleCommand(ctx, cmd); ack.Status != routesync.AckAccepted {
				t.Fatalf("initial BuildRegister ack = %+v", ack)
			}
			select {
			case <-buildEvents: // registered
			case <-time.After(time.Second):
				t.Fatal("initial registered event was not published")
			}
			stored, err := o.st.GetBuild(ctx, cmd.BuildID)
			if err != nil || stored == nil {
				t.Fatalf("GetBuild = %+v, %v", stored, err)
			}
			stored.Status, stored.ExecutionClaimed = types.BuildBuilding, true
			if err := o.st.PutBuild(ctx, stored); err != nil {
				t.Fatal(err)
			}
			stored.Status, stored.PersistID, stored.Reason = tc.state, tc.templateID, tc.reason
			if err := o.st.PutBuildTerminal(ctx, stored, nil); err != nil {
				t.Fatal(err)
			}
			terminal, err := o.st.GetBuild(ctx, cmd.BuildID)
			if err != nil || terminal == nil {
				t.Fatalf("terminal GetBuild = %+v, %v", terminal, err)
			}
			if _, present := terminal.Metadata[sandboxcfg.NsMMDS]; present || terminal.RegistrationMMDSRoutesDigest == "" {
				t.Fatalf("terminal Build retained MMDS routes or lost identity: %+v", terminal)
			}
			o.clusterBuildMu.Lock()
			delete(o.clusterBuilds, cmd.BuildID) // terminal cleanup or controller restart
			o.clusterBuildMu.Unlock()
			if err := o.dropClusterKey(ctx, fingerprint); err != nil {
				t.Fatal(err)
			}

			// Simulate the terminal event being lost with the original ACK. The
			// next exact Register replay must queue the durable result before ACK.
			if ack := o.HandleCommand(ctx, cmd); ack.Status != routesync.AckAccepted {
				t.Fatalf("terminal BuildRegister replay ack = %+v", ack)
			}
			select {
			case event := <-buildEvents:
				if event.BuildID != cmd.BuildID || event.State != string(tc.state) ||
					event.TemplateID != cmd.TemplateRef || event.PersistID != tc.templateID || event.Reason != tc.reason {
					t.Fatalf("terminal replay BuildEvent = %+v", event)
				}
			case <-time.After(time.Second):
				t.Fatal("terminal replay did not republish durable state")
			}

			changed := *cmd
			changed.CmdID = cmd.CmdID + "-changed-mmds"
			changed.Config = make(map[string]string, len(cmd.Config))
			for key, value := range cmd.Config {
				changed.Config[key] = value
			}
			changed.Config[sandboxcfg.NsMMDS] = `{"routes":[{"path":"/identity","data":"changed"}]}`
			if ack := o.HandleCommand(ctx, &changed); ack.Status != routesync.AckRejected || ack.HTTPStatus != http.StatusConflict {
				t.Fatalf("terminal MMDS-mismatched replay ack = %+v, want 409", ack)
			}
		})
	}
}

func TestPublishBuildStateRequiredDoesNotTreatStoreFailureAsDirectBuild(t *testing.T) {
	o := testOrch(t)
	if err := o.st.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	err := o.publishBuildStateRequired(ctx, "cluster-build-after-restart", string(types.BuildReady), "template", "")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("publish after durable ownership read failure err=%v, want context deadline", err)
	}
}

func TestIMGCreateDoesNotInheritRetainedBuildSandboxConfig(t *testing.T) {
	policy := sandboxcfg.NodeResourcePolicy{}
	policy.ApplyDefaults()
	cfg := &config.Config{Sandbox: config.SandboxConfig{Resources: configresolve.PublicSandboxResources(policy)}}
	o, ctx := newAsyncConnectTestOrchestrator(t, cfg, &countingLauncher{})
	blocked := &blockedCreateVS{entered: make(chan struct{}), gate: make(chan struct{})}
	o.vs = blocked
	defer close(blocked.gate)

	manifestKey := strings.Repeat("6", 64)
	apiSecret, apiKey := defaultTestCredentials(t, manifestKey)
	if _, err := o.st.AddKeyPair(ctx, store.KeyPair{APISecret: apiSecret, ManifestKey: manifestKey}, "test", 0, ""); err != nil {
		t.Fatal(err)
	}
	persistID := types.TemplateID{
		Profile: types.ProfileBare,
		Kind:    types.KindImg,
		Ref:     "manifest://" + strings.Repeat("a", 64),
	}.String()
	build := &types.Build{
		BuildID: "phase-resource-isolation", TemplateID: "transient-phase-resource-isolation",
		PersistID: persistID, APISecret: apiSecret, ManifestKey: manifestKey,
		Profile: types.ProfileBare, Kind: types.KindImg, Status: types.BuildReady,
		Resources: types.BuildResources{CPU: 8000, Memory: 16 << 30},
		Metadata: map[string]string{
			sandboxcfg.NsResource: `{"capacity":{"cpu":8,"memory":"8GiB"},"allocatable":{"memory":"1GiB"}}`,
		},
		CreatedUnix: time.Now().Unix(),
	}
	if err := o.st.PutBuild(ctx, build); err != nil {
		t.Fatal(err)
	}

	created, err := o.Create(ctx, api.CreateReq{
		APIKey: apiKey, TemplateID: build.TemplateID, TimeoutSec: 60,
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-blocked.entered:
	case <-time.After(time.Second):
		t.Fatal("IMG Create did not reach network attachment")
	}
	stored, err := o.st.Get(ctx, created.ID)
	if err != nil || stored == nil {
		t.Fatalf("created sandbox = %+v, err=%v", stored, err)
	}
	if _, leaked := stored.Metadata[sandboxcfg.NsResource]; leaked {
		t.Fatalf("phase ResourcePatch leaked into IMG Create metadata: %+v", stored.Metadata)
	}
	tmpl, err := types.ParseTemplateID(stored.TemplateID)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := o.prepareSandboxLaunch(ctx, stored, tmpl)
	if err != nil {
		t.Fatal(err)
	}
	if got := prepared.Resources.Capacity; got.CPU != policy.Capacity.CPU || got.Memory != policy.Capacity.Memory {
		t.Fatalf("IMG Create resources = %+v, want target-node defaults %+v", got, policy.Capacity)
	}
}

func TestBuildManifestConfigPerRegistration(t *testing.T) {
	cfg := &config.Config{ManifestConfig: "/etc/default.yaml"}
	maxBuilds := int64(4)
	cfg.Builder.Admission.Registration = &config.BuildAdmissionLimitConfig{MaxBuilds: &maxBuilds}
	cfg.Builder.ManifestConfigs = map[string]string{"a": "/etc/a.yaml", "b": "/etc/b.yaml", "relative": "relative.yaml"}
	o := testOrchCfg(t, cfg)
	ctx := context.Background()
	key, _, _ := allowlistedBuildIdentity(t, o)
	for _, name := range []string{"a,b", "b", "", "/etc/other.yaml", "relative"} {
		var opts types.BuildOptions
		if name != "" {
			_, parsed, err := buildcfg.Extract(map[string]string{buildcfg.NsBuilder: `{"manifest_config":"` + name + `"}`})
			if err != nil {
				t.Fatal(err)
			}
			opts = parsed
		}
		b, err := o.RegisterBuild(ctx, key, api.RegisterSpec{Profile: types.ProfileBare, Resources: testBuildResources(), Builder: opts})
		if name == "/etc/other.yaml" || name == "relative" {
			if !errors.Is(err, api.ErrBadRequest) {
				t.Fatalf("unlisted path: %v", err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		stored, err := o.st.GetBuild(ctx, b.BuildID)
		if err != nil || stored == nil || stored.Builder.ManifestConfig != name {
			t.Fatalf("profile %q not persisted: %v", name, err)
		}
		o.pend[b.BuildID] = &pendingBuild{build: stored, runDir: t.TempDir(), baseDir: t.TempDir()}
	}
	for id, p := range o.pend {
		spec, _, found, err := o.BuildSpecFor(ctx, "build:"+id)
		if err != nil || !found {
			t.Fatalf("BuildSpecFor: %v", err)
		}
		primary, _, _ := strings.Cut(p.build.Builder.ManifestConfig, ",")
		want := cfg.Builder.ManifestConfigs[primary]
		if want == "" {
			want = "/etc/default.yaml"
		}
		if p.build.Builder.ManifestConfig == "a,b" && (len(spec.Paths.ManifestMirrors) != 1 || spec.Paths.ManifestMirrors[0] != "/etc/b.yaml") {
			t.Fatalf("missing mirror in spec: %v", spec.Paths.ManifestMirrors)
		}
		if spec.Paths.ManifestConfig != want {
			t.Fatalf("got %q want %q", spec.Paths.ManifestConfig, want)
		}
	}
}

func TestInvalidManifestMirrors(t *testing.T) {
	cfg := &config.Config{ManifestConfig: "/default.yaml"}
	cfg.Builder.ManifestConfigs = map[string]string{"a": "/a.yaml", "b": "/b.yaml", "alias": "/a.yaml"}
	o := testOrchCfg(t, cfg)
	for _, names := range []string{"a,a", "a,alias", "a,missing", "a,b,b", "a,"} {
		if err := o.validateBuildOptions(types.BuildOptions{ManifestConfig: names}, false); !errors.Is(err, api.ErrBadRequest) {
			t.Fatalf("names %v: %v", names, err)
		}
	}
}
