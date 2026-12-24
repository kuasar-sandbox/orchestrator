package orch

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/config"
	"github.com/kuasar-sandbox/orchestrator/internal/migrationtoken"
	"github.com/kuasar-sandbox/orchestrator/internal/nodepath"
	"github.com/kuasar-sandbox/orchestrator/internal/routesync"
	"github.com/kuasar-sandbox/orchestrator/internal/sandboxcfg"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/vswitch"
)

func TestHandleClusterConnectExistingTargetIgnoresWithinLimitMigrationToken(t *testing.T) {
	o := testOrch(t)
	ctx := context.Background()
	manifestKey := strings.Repeat("6", 64)
	apiSecret := deriveTestAPISecret(t, manifestKey)
	fingerprint, err := store.APISecretHash(apiSecret)
	if err != nil {
		t.Fatal(err)
	}
	sb := &types.Sandbox{
		ID:            "stable-g1",
		Profile:       types.ProfileBare,
		Cluster:       &types.ClusterSandboxContext{Group: "group-a", RouteKey: "route-a"},
		StableIDValue: "stable",
		TemplateID:    types.TemplateID{Profile: types.ProfileBare, Kind: types.KindImg, Ref: "manifest://" + strings.Repeat("a", 64)}.String(),
		State:         types.StateRunning,
		DeadlineUnix:  1_900_000_000,
		APISecret:     apiSecret,
		ManifestKey:   manifestKey,
		CreatedUnix:   1,
	}
	materializeTestSandboxCredentials(t, sb)
	if err := o.st.Put(ctx, sb); err != nil {
		t.Fatal(err)
	}
	// Keep the asynchronous resume check on the in-memory running row so it is a
	// no-op and cannot race test cleanup through a launcher or the store.
	o.cache(sb)

	for name, token := range map[string]string{
		"malformed":             "not-a-kmt1-token",
		"exact limit malformed": strings.Repeat("!", migrationtoken.MaxWireSize),
	} {
		t.Run(name, func(t *testing.T) {
			ack := o.HandleCommand(ctx, &routesync.Command{
				CmdID: "connect-" + name, Kind: routesync.CmdConnect, SID: sb.ID,
				Profile: string(sb.Profile), APISecretFingerprint: fingerprint,
				Cluster: &routesync.ClusterSandboxContext{
					Group: "group-a", RouteKey: "route-a", StableID: "stable",
				},
				MigrationToken: token,
			})
			if ack.Status != routesync.AckAccepted {
				t.Fatalf("existing-target connect ack = %+v", ack)
			}
			if ack.Connect == nil || ack.Connect.NodeSandboxID != sb.ID ||
				ack.Connect.TemplateID != sb.TemplateID || ack.Connect.Profile != string(sb.Profile) ||
				ack.Connect.ForwardAccessToken != sb.ForwardAccessToken {
				t.Fatalf("existing-target connect result = %+v, sandbox = %+v", ack.Connect, sb)
			}
			if ack.Connect.EnvdAccessToken != "" || ack.Connect.TrafficAccessToken != "" {
				t.Fatalf("bare connect result exposed e2b tokens: %+v", ack.Connect)
			}
		})
	}
	preserved, err := o.st.Get(ctx, sb.ID)
	if err != nil || preserved == nil || preserved.DeadlineUnix != sb.DeadlineUnix {
		t.Fatalf("connect without timeout changed deadline: sandbox=%+v err=%v", preserved, err)
	}

	ack := o.HandleCommand(ctx, &routesync.Command{
		CmdID: "connect-oversized", Kind: routesync.CmdConnect, SID: sb.ID,
		Profile: string(sb.Profile), APISecretFingerprint: fingerprint,
		Cluster: &routesync.ClusterSandboxContext{
			Group: "group-a", RouteKey: "route-a", StableID: "stable",
		},
		MigrationToken: strings.Repeat("!", migrationtoken.MaxWireSize+1),
	})
	if ack.Status != routesync.AckRejected || ack.Reason != migrationtoken.ErrTokenTooLarge.Error() ||
		ack.HTTPStatus != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized existing-target connect ack = %+v", ack)
	}
}

func TestClusterCommandRejectMapsMigrationErrors(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		wantStatus int
		wantReason string
	}{
		{name: "malformed", err: migrationtoken.ErrMalformedToken, wantStatus: http.StatusBadRequest, wantReason: "invalid migration token"},
		{name: "invalid payload", err: migrationtoken.ErrInvalidPayload, wantStatus: http.StatusBadRequest, wantReason: "invalid migration token"},
		{name: "authentication", err: migrationtoken.ErrAuthentication, wantStatus: http.StatusForbidden, wantReason: "migration credential not allowed"},
		{name: "fingerprint", err: migrationtoken.ErrCredentialMismatch, wantStatus: http.StatusForbidden, wantReason: "migration credential not allowed"},
		{name: "incompatible", err: migrationtoken.ErrIncompatible, wantStatus: http.StatusConflict, wantReason: "target environment incompatible"},
		{name: "memory unavailable", err: types.ErrMemoryUnavailable, wantStatus: http.StatusConflict, wantReason: types.ErrMemoryUnavailable.Error()},
		{name: "launch mode conflict", err: types.ErrLaunchModeConflict, wantStatus: http.StatusConflict, wantReason: types.ErrLaunchModeConflict.Error()},
		{name: "too large", err: migrationtoken.ErrTokenTooLarge, wantStatus: http.StatusRequestEntityTooLarge, wantReason: migrationtoken.ErrTokenTooLarge.Error()},
		{name: "proxy unavailable", err: api.ErrProxyUnavailable, wantStatus: http.StatusServiceUnavailable, wantReason: api.ErrProxyUnavailable.Error()},
		{name: "unclassified", err: errors.New("ordinary rejection"), wantReason: "private-detail: ordinary rejection"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ack := reject(&routesync.Command{CmdID: "connect-rejected"}, fmt.Errorf("private-detail: %w", tc.err))
			if ack.Status != routesync.AckRejected || ack.HTTPStatus != tc.wantStatus || ack.Reason != tc.wantReason {
				t.Fatalf("ack = %+v, want status=%d reason=%q", ack, tc.wantStatus, tc.wantReason)
			}
			if tc.wantStatus != 0 && strings.Contains(ack.Reason, "private-detail") {
				t.Fatalf("typed rejection exposed private detail: %+v", ack)
			}
		})
	}
}

func TestHandleClusterConnectMissingTargetRequiresMigrationToken(t *testing.T) {
	o := testOrch(t)
	ack := o.HandleCommand(context.Background(), &routesync.Command{
		CmdID: "connect-missing", Kind: routesync.CmdConnect, SID: "stable-g1",
		Profile: string(types.ProfileBare), APISecretFingerprint: strings.Repeat("a", 64),
		Cluster: &routesync.ClusterSandboxContext{
			Group: "group-a", RouteKey: "route-a", StableID: "stable",
		},
	})
	if ack.Status != routesync.AckRejected || !strings.Contains(ack.Reason, "sandbox not found") {
		t.Fatalf("missing-target connect ack = %+v", ack)
	}
	if sb, err := o.st.Get(context.Background(), "stable-g1"); err != nil || sb != nil {
		t.Fatalf("missing-target connect inserted a row: sandbox=%+v err=%v", sb, err)
	}
}

func TestHandleClusterConnectRejectsTimeoutDurationOverflow(t *testing.T) {
	for _, timeout := range []int{-1, int(routesync.MaxConnectTimeoutSeconds + 1)} {
		ack := testOrch(t).HandleCommand(context.Background(), &routesync.Command{
			CmdID: "connect-invalid-timeout", Kind: routesync.CmdConnect,
			TimeoutSeconds: timeout,
		})
		if ack.Status != routesync.AckRejected || ack.HTTPStatus != http.StatusBadRequest ||
			ack.Reason != "connect timeout is out of range" {
			t.Fatalf("timeout %d ack = %+v", timeout, ack)
		}
	}
}

func TestClusterConnectDeadlineAcceptsMaximumDuration(t *testing.T) {
	now := time.Now().Unix()
	deadline := clusterConnectDeadline(int(routesync.MaxConnectTimeoutSeconds))
	if deadline <= now {
		t.Fatalf("maximum connect timeout deadline = %d, want later than %d", deadline, now)
	}
}

func TestHandleClusterConnectResumeModeMatrix(t *testing.T) {
	for _, test := range []struct {
		name       string
		sourceKind types.ResumeSourceKind
		memory     *bool
		wantMode   types.LaunchMode
		wantErr    error
	}{
		{name: "snapshot auto", sourceKind: types.ResumeSourceSnapshot, wantMode: types.LaunchMemory},
		{name: "snapshot memory", sourceKind: types.ResumeSourceSnapshot, memory: resumeMemoryOption(true), wantMode: types.LaunchMemory},
		{name: "snapshot cold", sourceKind: types.ResumeSourceSnapshot, memory: resumeMemoryOption(false), wantMode: types.LaunchCold},
		{name: "sandbox auto", sourceKind: types.ResumeSourceSandbox, wantMode: types.LaunchCold},
		{name: "sandbox cold", sourceKind: types.ResumeSourceSandbox, memory: resumeMemoryOption(false), wantMode: types.LaunchCold},
		{name: "sandbox memory unavailable", sourceKind: types.ResumeSourceSandbox, memory: resumeMemoryOption(true), wantErr: types.ErrMemoryUnavailable},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := &config.Config{}
			startGate := make(chan struct{})
			launchModes := make(chan string, 1)
			lc := &countingLauncher{startGate: startGate, artifactLaunchModes: launchModes}
			o, ctx := newAsyncConnectTestOrchestrator(t, cfg, lc)
			manifestKey := strings.Repeat("6", 64)
			apiSecret := deriveTestAPISecret(t, manifestKey)
			fingerprint, err := store.APISecretHash(apiSecret)
			if err != nil {
				t.Fatal(err)
			}
			extension := ".snapshot"
			if test.sourceKind == types.ResumeSourceSandbox {
				extension = ".sandbox"
			}
			sb := &types.Sandbox{
				ID: "cluster-resume-mode", Profile: types.ProfileBare,
				Cluster: &types.ClusterSandboxContext{Group: "/g", RouteKey: "rk"}, StableIDValue: "stable",
				TemplateID: types.TemplateID{Profile: types.ProfileBare, Kind: types.KindImg, Ref: "manifest://" + strings.Repeat("7", 64)}.String(),
				State:      types.StatePaused, ResumeSource: types.ResumeSource{
					SandboxRef: map[types.ResumeSourceKind]string{types.ResumeSourceSnapshot: "manifest://eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"}[test.sourceKind],
					Kind:       test.sourceKind, Ref: "file://" + strings.Repeat("8", 64) + extension + "@location:cluster-mode",
				},
				APISecret: apiSecret, ManifestKey: manifestKey,
				RunDir: nodepath.SandboxRunDir(cfg.Paths.RunRoot, "cluster-resume-mode"), BaseDir: nodepath.SandboxBaseDir(cfg.Paths.BaseRoot, "cluster-resume-mode"), CreatedUnix: 1,
			}
			materializeTestSandboxCredentials(t, sb)
			if err := o.st.Put(ctx, sb); err != nil {
				t.Fatal(err)
			}
			cmd := &routesync.Command{
				CmdID: "connect-cluster-resume-mode", Kind: routesync.CmdConnect, SID: sb.ID,
				Profile: string(sb.Profile), APISecretFingerprint: fingerprint, Memory: test.memory,
				Cluster: &routesync.ClusterSandboxContext{Group: sb.Cluster.Group, RouteKey: sb.Cluster.RouteKey, StableID: sb.StableID()},
			}
			ack := o.HandleCommand(ctx, cmd)
			if test.wantErr != nil {
				if ack.Status != routesync.AckRejected || ack.HTTPStatus != http.StatusConflict || ack.Reason != test.wantErr.Error() {
					t.Fatalf("cluster conflict ack = %+v", ack)
				}
				stored, err := o.st.Get(ctx, sb.ID)
				if err != nil || stored == nil || stored.State != types.StatePaused || stored.LaunchMode != "" || stored.ResumeSource != sb.ResumeSource {
					t.Fatalf("cluster conflict changed row = %+v, %v", stored, err)
				}
				return
			}
			if ack.Status != routesync.AckAccepted || ack.Connect == nil {
				t.Fatalf("cluster Connect ack = %+v", ack)
			}
			stored, err := o.st.Get(ctx, sb.ID)
			if err != nil || stored == nil || stored.State != types.StateStarting || stored.LaunchMode != test.wantMode {
				t.Fatalf("durable cluster resume = %+v, %v", stored, err)
			}
			close(startGate)
			select {
			case got := <-launchModes:
				if got != string(test.wantMode) {
					t.Fatalf("cluster task launch mode = %q, want %q", got, test.wantMode)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("cluster task did not receive accepted launch mode")
			}
			waitForSandbox(t, o, ctx, sb.ID, func(current *types.Sandbox) bool {
				return current.State == types.StateRunning
			}, "running after cluster mode-selected resume")
		})
	}
}

func TestHandleClusterConnectPersistsImportedDeadlineBeforeAck(t *testing.T) {
	fixture := newClusterConnectFixture(t)
	failingVS := &failingClusterConnectVS{attempted: make(chan struct{}, 1)}
	fixture.o.vs = failingVS

	cmd := fixture.command("stable-g1", fixture.token)
	cmd.TimeoutSeconds = 41
	deadlineFloor := time.Now().Add(40 * time.Second).Unix()
	ack := fixture.o.HandleCommand(context.Background(), cmd)
	if ack.Status != routesync.AckAccepted || ack.Connect == nil {
		t.Fatalf("missing-target connect = %+v", ack)
	}
	stored, err := fixture.o.st.Get(context.Background(), cmd.SID)
	if err != nil || stored == nil {
		t.Fatalf("read imported target: sandbox=%+v err=%v", stored, err)
	}
	if stored.DeadlineUnix < deadlineFloor || stored.DeadlineUnix > time.Now().Add(42*time.Second).Unix() {
		t.Fatalf("inserted deadline = %d, want approximately now+41s", stored.DeadlineUnix)
	}
	waitClusterConnectAttempt(t, failingVS.attempted)
	waitForSandbox(t, fixture.o, context.Background(), cmd.SID, func(sb *types.Sandbox) bool {
		return sb.State == types.StatePaused
	}, "deadline test resume rollback")

	// Reopen the same KMT target on a conductor whose default is much longer.
	// An existing-target command can retry without the migration token.
	cfg := *fixture.o.cfg
	cfg.Sandbox.TimeoutSec = 900
	restarted := testOrchCfgAt(t, &cfg, fixture.dbPath)
	startClusterConnectLauncher(t, restarted)
	retryVS := &failingClusterConnectVS{attempted: make(chan struct{}, 1)}
	restarted.vs = retryVS
	retry := fixture.command(cmd.SID, "")
	retry.CmdID = "retry-after-restart"
	if ack := restarted.HandleCommand(context.Background(), retry); ack.Status != routesync.AckAccepted {
		t.Fatalf("restarted target connect = %+v", ack)
	}
	waitClusterConnectAttempt(t, retryVS.attempted)
	after := waitForSandbox(t, restarted, context.Background(), cmd.SID, func(sb *types.Sandbox) bool {
		return sb.State == types.StatePaused
	}, "restarted cluster resume rollback")
	if after.DeadlineUnix != stored.DeadlineUnix {
		t.Fatalf("retry deadline = %d, want %d", after.DeadlineUnix, stored.DeadlineUnix)
	}
}

func TestHandleClusterConnectExistingTargetRejectsDeadlineUpdateFailure(t *testing.T) {
	fixture := newClusterConnectFixture(t)
	failingVS := &failingClusterConnectVS{attempted: make(chan struct{}, 2)}
	fixture.o.vs = failingVS

	initial := fixture.command("stable-g1", fixture.token)
	if ack := fixture.o.HandleCommand(context.Background(), initial); ack.Status != routesync.AckAccepted {
		t.Fatalf("initial import ack = %+v", ack)
	}
	waitClusterConnectAttempt(t, failingVS.attempted)
	waitForSandbox(t, fixture.o, context.Background(), initial.SID, func(sb *types.Sandbox) bool {
		return sb.State == types.StatePaused
	}, "initial failed resume rollback")
	before, err := fixture.o.st.Get(context.Background(), initial.SID)
	if err != nil || before == nil {
		t.Fatalf("read initial target: sandbox=%+v err=%v", before, err)
	}

	installStoreTrigger(t, fixture.dbPath, `CREATE TRIGGER fail_existing_connect_deadline BEFORE UPDATE OF deadline_unix ON sandboxes BEGIN SELECT RAISE(ABORT, 'forced existing deadline update failure'); END`)
	retry := fixture.command(initial.SID, "malformed-token-is-ignored")
	retry.CmdID = "connect-existing-timeout"
	retry.TimeoutSeconds = 23
	ack := fixture.o.HandleCommand(context.Background(), retry)
	if ack.Status != routesync.AckRejected || ack.Connect != nil || !strings.Contains(ack.Reason, "begin resume") {
		t.Fatalf("existing-target deadline failure ack = %+v", ack)
	}
	after, err := fixture.o.st.Get(context.Background(), initial.SID)
	if err != nil || after == nil || after.DeadlineUnix != before.DeadlineUnix {
		t.Fatalf("failed existing deadline update changed row: before=%+v after=%+v err=%v", before, after, err)
	}
}

func TestLaterClusterConnectTimeoutWinsAfterAsyncResume(t *testing.T) {
	cfg := &config.Config{}
	cfg.Sandbox.TimeoutSec = 900
	started := make(chan struct{}, 4)
	startGate := make(chan struct{})
	lc := &countingLauncher{started: started, startGate: startGate}
	o, ctx := newAsyncConnectTestOrchestrator(t, cfg, lc)

	manifestKey := strings.Repeat("6", 64)
	sb := &types.Sandbox{
		ID:            "cluster-timeout-target",
		Profile:       types.ProfileBare,
		Cluster:       &types.ClusterSandboxContext{Group: "/tenant/workloads", RouteKey: "route-stable"},
		StableIDValue: "stable",
		TemplateID:    types.TemplateID{Profile: types.ProfileBare, Kind: types.KindImg, Ref: "manifest://" + strings.Repeat("7", 64)}.String(),
		State:         types.StatePaused,
		ResumeSource:  types.ResumeSource{SandboxRef: "manifest://eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee", Kind: types.ResumeSourceSnapshot, Ref: "manifest://" + strings.Repeat("8", 64)},
		APISecret:     deriveTestAPISecret(t, manifestKey),
		ManifestKey:   manifestKey,
		RunDir:        nodepath.SandboxRunDir(cfg.Paths.RunRoot, "cluster-timeout-target"),
		BaseDir:       nodepath.SandboxBaseDir(cfg.Paths.BaseRoot, "cluster-timeout-target"),
		CreatedUnix:   1,
		DeadlineUnix:  10,
	}
	materializeTestSandboxCredentials(t, sb)
	if err := o.st.Put(ctx, sb); err != nil {
		t.Fatal(err)
	}
	fingerprint, err := store.APISecretHash(sb.APISecret)
	if err != nil {
		t.Fatal(err)
	}
	command := func(cmdID string, timeout int) *routesync.Command {
		return &routesync.Command{
			CmdID: cmdID, Kind: routesync.CmdConnect, SID: sb.ID,
			Profile: string(sb.Profile), APISecretFingerprint: fingerprint,
			TimeoutSeconds: timeout,
			Cluster: &routesync.ClusterSandboxContext{
				Group: sb.Cluster.Group, RouteKey: sb.Cluster.RouteKey,
				StableID: sb.StableID(),
			},
		}
	}

	if ack := o.HandleCommand(ctx, command("connect-resume", 0)); ack.Status != routesync.AckAccepted || ack.Connect == nil {
		t.Fatalf("initial cluster connect = %+v", ack)
	}
	waitForLauncherStart(t, started)

	before := time.Now().Unix()
	done := make(chan *routesync.CmdAck, 1)
	go func() { done <- o.HandleCommand(ctx, command("connect-timeout", 91)) }()
	var ack *routesync.CmdAck
	select {
	case ack = <-done:
		if ack.Status != routesync.AckAccepted || ack.Connect == nil {
			t.Fatalf("later cluster Connect = %+v", ack)
		}
	case <-time.After(time.Second):
		t.Fatal("later cluster Connect waited for the blocked starting resume")
	}
	starting, err := o.st.Get(ctx, sb.ID)
	if err != nil || starting == nil || starting.State != types.StateStarting {
		t.Fatalf("sandbox while resume is blocked = %+v, %v", starting, err)
	}
	if starting.DeadlineUnix < before+90 || starting.DeadlineUnix > time.Now().Unix()+92 {
		t.Fatalf("deadline = %d, want the later Connect timeout", starting.DeadlineUnix)
	}
	close(startGate)
	stored := waitForSandbox(t, o, ctx, sb.ID, func(current *types.Sandbox) bool {
		return current.State == types.StateRunning
	}, "running after later cluster Connect")
	stored, err = o.st.Get(ctx, sb.ID)
	if err != nil || stored == nil || stored.State != types.StateRunning {
		t.Fatalf("sandbox after resume = %+v, %v", stored, err)
	}
	if stored.DeadlineUnix != starting.DeadlineUnix {
		t.Fatalf("running deadline = %d, want accepted starting deadline %d", stored.DeadlineUnix, starting.DeadlineUnix)
	}
	if cached := o.lookup(sb.ID); cached == nil || cached.DeadlineUnix != stored.DeadlineUnix {
		t.Fatalf("cache deadline differs from stored sandbox: cached=%+v stored=%+v", cached, stored)
	}
}

func TestClusterConnectResumeFailureRepublishesPausedRouteAndAllowsRetry(t *testing.T) {
	fixture := newClusterConnectFixture(t)
	failingVS := &failingClusterConnectVS{attempted: make(chan struct{}, 2)}
	fixture.o.vs = failingVS
	events, cancel := fixture.o.Subscribe()
	defer cancel()

	cmd := fixture.command("stable-g1", fixture.token)
	if ack := fixture.o.HandleCommand(context.Background(), cmd); ack.Status != routesync.AckAccepted || ack.Connect == nil {
		t.Fatalf("initial connect ack = %+v", ack)
	}
	waitClusterConnectAttempt(t, failingVS.attempted)
	waitClusterRouteStates(t, events, cmd.SID, routesync.StateStarting, routesync.StateStarting, routesync.StatePaused)
	if stored, err := fixture.o.st.Get(context.Background(), cmd.SID); err != nil || stored == nil || stored.State != types.StatePaused {
		t.Fatalf("failed resume row = %+v err=%v, want paused", stored, err)
	}

	retry := fixture.command(cmd.SID, "malformed-token-is-ignored")
	retry.CmdID = "connect-retry"
	if ack := fixture.o.HandleCommand(context.Background(), retry); ack.Status != routesync.AckAccepted || ack.Connect == nil {
		t.Fatalf("retry connect ack = %+v", ack)
	}
	waitClusterConnectAttempt(t, failingVS.attempted)
	waitClusterRouteStates(t, events, cmd.SID, routesync.StateStarting, routesync.StateStarting, routesync.StatePaused)
}

func TestClusterConnectLateResumeFailureRestoresPausedRouteAndAllowsRetry(t *testing.T) {
	dir := t.TempDir()
	runtimePath := filepath.Join(dir, "runtime.erofs")
	if err := os.WriteFile(runtimePath, []byte("runtime"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{}
	cfg.Sandbox.Boot.Runtime = runtimePath
	cfg.Sandbox.Network.E2B.InnerIP = "169.254.0.21/30"
	started := make(chan struct{}, 2)
	lc := &countingLauncher{started: started}
	o, ctx := newAsyncConnectTestOrchestrator(t, cfg, lc)
	// Keep the failure late (after resource and runner publication) even under
	// the race detector; the missing readiness connection remains the terminal
	// trigger, so a tiny scheduler-sensitive timeout adds no coverage.
	o.sandboxReadyTimeout = time.Second

	manifestKey := strings.Repeat("6", 64)
	apiSecret := deriveTestAPISecret(t, manifestKey)
	fingerprint, err := store.APISecretHash(apiSecret)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := o.st.AddKeyPair(ctx, store.KeyPair{APISecret: apiSecret, ManifestKey: manifestKey}, "", 0, ""); err != nil {
		t.Fatal(err)
	}
	const sid = "stable-g0"
	sb := &types.Sandbox{
		ID: sid, Profile: types.ProfileE2B,
		Cluster:       &types.ClusterSandboxContext{Group: "/tenant/workloads", RouteKey: "route-stable"},
		StableIDValue: "stable",
		TemplateID:    types.TemplateID{Profile: types.ProfileE2B, Kind: types.KindImg, Ref: "manifest://" + strings.Repeat("a", 64)}.String(),
		State:         types.StatePaused,
		ResumeSource:  types.ResumeSource{SandboxRef: "manifest://eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee", Kind: types.ResumeSourceSnapshot, Ref: "manifest://" + strings.Repeat("b", 64)},
		APISecret:     apiSecret,
		ManifestKey:   manifestKey,
		RunDir:        nodepath.SandboxRunDir(cfg.Paths.RunRoot, sid),
		BaseDir:       nodepath.SandboxBaseDir(cfg.Paths.BaseRoot, sid),
		EnvdUDS:       filepath.Join(nodepath.SandboxRunDir(cfg.Paths.RunRoot, sid), "envd.sock"),
		CiUDS:         filepath.Join(nodepath.SandboxRunDir(cfg.Paths.RunRoot, sid), "ci.sock"),
		CreatedUnix:   1,
	}
	materializeTestSandboxCredentials(t, sb)
	if err := o.st.Put(ctx, sb); err != nil {
		t.Fatal(err)
	}
	events, cancel := o.Subscribe()
	defer cancel()

	connect := func(cmdID string) {
		t.Helper()
		ack := o.HandleCommand(ctx, &routesync.Command{
			CmdID: cmdID, Kind: routesync.CmdConnect, SID: sid,
			Profile: string(types.ProfileE2B), APISecretFingerprint: fingerprint,
			Cluster: &routesync.ClusterSandboxContext{
				Group: sb.Cluster.Group, RouteKey: sb.Cluster.RouteKey, StableID: sb.StableID(),
			},
		})
		if ack.Status != routesync.AckAccepted || ack.Connect == nil {
			t.Fatalf("cluster connect ack = %+v", ack)
		}
		waitForLauncherStart(t, started)
		// The last starting update withdraws the network before publishing paused.
		waitClusterRouteStates(t, events, sid,
			routesync.StateStarting, routesync.StateStarting, routesync.StateStarting, routesync.StateStarting, routesync.StatePaused)
		stored, err := o.st.Get(ctx, sid)
		if err != nil || stored == nil || stored.State != types.StatePaused {
			t.Fatalf("late resume failure row = %+v err=%v, want paused", stored, err)
		}
	}

	connect("connect-late-failure")
	connect("connect-late-failure-retry")
	if got := lc.starts.Load(); got != 2 {
		t.Fatalf("launcher starts = %d, want 2", got)
	}
}

func waitClusterConnectAttempt(t *testing.T, attempted <-chan struct{}) {
	t.Helper()
	select {
	case <-attempted:
	case <-time.After(2 * time.Second):
		t.Fatal("asynchronous cluster resume did not reach the failing vswitch")
	}
}

func waitPausedClusterRoute(t *testing.T, events <-chan routesync.Event, sid string) {
	t.Helper()
	waitClusterRouteStates(t, events, sid, routesync.StatePaused)
}

func waitClusterRouteStates(t *testing.T, events <-chan routesync.Event, sid string, states ...string) {
	t.Helper()
	for _, state := range states {
		select {
		case event := <-events:
			if event.Kind != routesync.TypeUpsert || event.Route.SandboxID != sid || event.Route.State != state {
				t.Fatalf("resume failure event = %+v, want %s upsert for %s", event, state, sid)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("resume failure did not publish %s route", state)
		}
	}
}

func TestHandleClusterConnectImportsBeforeAckAndResumesAsynchronously(t *testing.T) {
	fixture := newClusterConnectFixture(t)
	blocker := &blockingClusterConnectVS{
		started:  make(chan struct{}),
		returned: make(chan struct{}),
	}
	fixture.o.vs = blocker
	asyncCtx, cancel := context.WithCancel(context.Background())
	fixture.o.SetClusterContext(asyncCtx)
	t.Cleanup(func() {
		cancel()
		select {
		case <-blocker.returned:
		case <-time.After(2 * time.Second):
			t.Error("asynchronous cluster resume did not stop")
		}
	})

	cmd := fixture.command("stable-g1", fixture.token)
	cmd.TimeoutSeconds = 37
	deadlineFloor := time.Now().Add(36 * time.Second).Unix()
	ack := fixture.o.HandleCommand(context.Background(), cmd)
	if ack.Status != routesync.AckAccepted {
		t.Fatalf("cluster migration connect ack = %+v", ack)
	}
	if ack.Connect == nil || ack.Connect.NodeSandboxID != cmd.SID ||
		ack.Connect.TemplateID != fixture.source.TemplateID || ack.Connect.Profile != string(fixture.source.Profile) ||
		ack.Connect.EnvdAccessToken != fixture.source.EnvdAccessToken ||
		ack.Connect.TrafficAccessToken != fixture.source.TrafficAccessToken ||
		ack.Connect.ForwardAccessToken != fixture.source.ForwardAccessToken {
		t.Fatalf("cluster migration connect result = %+v", ack.Connect)
	}

	// HandleCommand may return Accepted only after KMT authentication, import,
	// and the atomic paused -> starting transition have completed. The async
	// worker is allowed to bind RunID immediately after that acceptance.
	got, err := fixture.o.st.Get(context.Background(), cmd.SID)
	if err != nil || got == nil {
		t.Fatalf("imported row is not visible after Ack: sandbox=%+v err=%v", got, err)
	}
	if got.ID != "stable-g1" || got.State != types.StateStarting || got.Profile != fixture.source.Profile ||
		got.StableID() != fixture.source.StableID() || got.CreatedUnix != fixture.source.CreatedUnix {
		t.Fatalf("imported identity/state = %+v", got)
	}
	if got.DeadlineUnix < deadlineFloor || got.DeadlineUnix > time.Now().Add(38*time.Second).Unix() {
		t.Fatalf("persisted connect deadline = %d, want approximately now+37s", got.DeadlineUnix)
	}
	if got.Cluster == nil || got.Cluster.Group != cmd.Cluster.Group || got.Cluster.RouteKey != cmd.Cluster.RouteKey {
		t.Fatalf("imported cluster context = %+v, command = %+v", got.Cluster, cmd.Cluster)
	}
	if got.APISecret != fixture.pair.APISecret || got.ManifestKey != fixture.pair.ManifestKey {
		t.Fatal("import did not use the target node key row for raw credential roots")
	}
	assertMigrationCredentialsEqual(t, sandboxCredentials(got), sandboxCredentials(fixture.source))

	select {
	case <-blocker.started:
		// Reaching the blocked attach proves resume was scheduled after the
		// synchronous import instead of being included in the Ack path.
	case <-time.After(2 * time.Second):
		current, getErr := fixture.o.st.Get(context.Background(), cmd.SID)
		attempt, active := fixture.o.launches.Lookup(cmd.SID)
		var launchErr error
		if active {
			launchErr = attempt.result()
		}
		t.Fatalf("accepted cluster connect did not schedule asynchronous resume: current=%+v get=%v active=%t launch=%v task=%v starts=%d stops=%d", current, getErr, active, launchErr, fixture.launcher.taskError(), fixture.launcher.starts.Load(), fixture.launcher.stops.Load())
	}
	blocked, err := fixture.o.st.Get(context.Background(), cmd.SID)
	if err != nil || blocked == nil || blocked.State != types.StateStarting || blocked.RunID == "" ||
		blocked.VswitchPort != "" || blocked.FloatingIP != "" {
		t.Fatalf("blocked asynchronous resume ownership = %+v, %v", blocked, err)
	}
	cancel()
	select {
	case <-blocker.returned:
	case <-time.After(2 * time.Second):
		t.Fatal("asynchronous cluster resume did not observe cancellation")
	}
}

func TestClusterConnectResultEnforcesProfileCredentialShape(t *testing.T) {
	base := &types.Sandbox{
		ID: "stable-g1", Profile: types.ProfileBare,
		TemplateID:         types.TemplateID{Profile: types.ProfileBare, Kind: types.KindImg, Ref: "manifest://" + strings.Repeat("a", 64)}.String(),
		ForwardAccessToken: "kat1.forward",
	}
	result, err := clusterConnectResult(base)
	if err != nil {
		t.Fatalf("bare result: %v", err)
	}
	if result.EnvdAccessToken != "" || result.TrafficAccessToken != "" {
		t.Fatalf("bare result = %+v", result)
	}

	e2b := *base
	e2b.Profile = types.ProfileE2B
	e2b.TemplateID = types.TemplateID{Profile: types.ProfileE2B, Kind: types.KindImg, Ref: "manifest://" + strings.Repeat("b", 64)}.String()
	if _, err := clusterConnectResult(&e2b); err == nil {
		t.Fatal("e2b result accepted missing e2b access tokens")
	}
	e2b.EnvdAccessToken = "envd"
	e2b.TrafficAccessToken = "traffic"
	if result, err = clusterConnectResult(&e2b); err != nil {
		t.Fatalf("e2b result: %v", err)
	} else if result.EnvdAccessToken != "envd" || result.TrafficAccessToken != "traffic" {
		t.Fatalf("e2b result = %+v", result)
	}

	bareWithE2BTokens := *base
	bareWithE2BTokens.EnvdAccessToken = "envd"
	if _, err := clusterConnectResult(&bareWithE2BTokens); err == nil {
		t.Fatal("bare result accepted an e2b access token")
	}
}

func TestPrepareClusterConnectRejectsTokenMismatchBeforeInsert(t *testing.T) {
	for name, mutate := range map[string]func(*testing.T, *clusterConnectFixture, *routesync.Command) error{
		"profile": func(_ *testing.T, _ *clusterConnectFixture, cmd *routesync.Command) error {
			cmd.Profile = string(types.ProfileBare)
			return migrationtoken.ErrIncompatible
		},
		"stable ID": func(_ *testing.T, _ *clusterConnectFixture, cmd *routesync.Command) error {
			cmd.Cluster.StableID = "other-stable"
			return migrationtoken.ErrIncompatible
		},
		"API secret fingerprint": func(t *testing.T, fixture *clusterConnectFixture, cmd *routesync.Command) error {
			alternate := store.KeyPair{APISecret: strings.Repeat("1", 64), ManifestKey: fixture.pair.ManifestKey}
			if _, err := fixture.o.st.AddKeyPair(context.Background(), alternate, "", 0, ""); err != nil {
				t.Fatal(err)
			}
			fingerprint, err := store.APISecretHash(alternate.APISecret)
			if err != nil {
				t.Fatal(err)
			}
			cmd.APISecretFingerprint = fingerprint
			cmd.Cluster.Group = "/alternate-owner"
			cmd.GroupAPIKey, cmd.ExpectedGroupVersion = clusterGroupFixture(t, fixture.o, fingerprint, cmd.Cluster.Group)
			return migrationtoken.ErrCredentialMismatch
		},
		"runtime": func(t *testing.T, fixture *clusterConnectFixture, _ *routesync.Command) error {
			installSnapshotRuntimeAdmissionStub(t, fixture.o, "incompatible")
			return migrationtoken.ErrIncompatible
		},
	} {
		t.Run(name, func(t *testing.T) {
			fixture := newClusterConnectFixture(t)
			cmd := fixture.command("stable-g1", fixture.token)
			wantErr := mutate(t, fixture, cmd)
			if _, err := fixture.o.prepareClusterConnect(context.Background(), cmd, 0); !errors.Is(err, wantErr) {
				t.Fatalf("prepareClusterConnect error = %v, want %v", err, wantErr)
			}
			if sb, err := fixture.o.st.Get(context.Background(), cmd.SID); err != nil || sb != nil {
				t.Fatalf("mismatched token inserted target: sandbox=%+v err=%v", sb, err)
			}
		})
	}
}

func TestPrepareClusterConnectConcurrentTargetIsInsertOnly(t *testing.T) {
	fixture := newClusterConnectFixture(t)
	sources := []*types.Sandbox{fixture.source, cloneClusterMigrationSource(fixture.source)}
	sources[0].CreatedUnix = 101
	sources[0].Metadata = map[string]string{"candidate": "first"}
	if err := materializeSandboxCredentials(sources[0], sandboxcfg.Credentials{
		ServiceSecret: strings.Repeat("1", 64), EnvdAccessToken: "envd-first", TrafficAccessToken: "traffic-first",
	}); err != nil {
		t.Fatal(err)
	}
	sources[1].CreatedUnix = 202
	sources[1].Metadata = map[string]string{"candidate": "second"}
	if err := materializeSandboxCredentials(sources[1], sandboxcfg.Credentials{
		ServiceSecret: strings.Repeat("2", 64), EnvdAccessToken: "envd-second", TrafficAccessToken: "traffic-second",
	}); err != nil {
		t.Fatal(err)
	}
	tokens := make([]string, len(sources))
	for i, source := range sources {
		var err error
		tokens[i], err = fixture.o.mintSandboxToken(source, source.ResumeSource)
		if err != nil {
			t.Fatal(err)
		}
	}

	type result struct {
		sandbox *types.Sandbox
		err     error
	}
	results := make(chan result, len(tokens))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, token := range tokens {
		wg.Add(1)
		go func(i int, token string) {
			defer wg.Done()
			<-start
			sb, err := fixture.o.prepareClusterConnect(context.Background(), fixture.command("stable-g1", token), 0)
			results <- result{sandbox: sb, err: err}
		}(i, token)
	}
	close(start)
	wg.Wait()
	close(results)

	stored, err := fixture.o.st.Get(context.Background(), "stable-g1")
	if err != nil || stored == nil {
		t.Fatalf("concurrent import target = %+v, %v", stored, err)
	}
	storedSignature := clusterMigrationSignatureOf(stored)
	wantFirst := clusterMigrationSignatureOf(sources[0])
	wantSecond := clusterMigrationSignatureOf(sources[1])
	if !reflect.DeepEqual(storedSignature, wantFirst) && !reflect.DeepEqual(storedSignature, wantSecond) {
		t.Fatalf("concurrent imports produced a mixed/unknown row: %+v", storedSignature)
	}
	for got := range results {
		if got.err != nil {
			t.Fatalf("concurrent prepareClusterConnect: %v", got.err)
		}
		if !reflect.DeepEqual(clusterMigrationSignatureOf(got.sandbox), storedSignature) {
			t.Fatal("a concurrent same-target connect returned a row that was later overwritten")
		}
	}
}

func TestHandleClusterConnectRejectsInvalidTargetID(t *testing.T) {
	for _, sid := range []string{"", "UPPER-g1", "stable/g1", "-stable-g1", strings.Repeat("a", 58)} {
		t.Run(sid, func(t *testing.T) {
			o := testOrch(t)
			ack := o.HandleCommand(context.Background(), &routesync.Command{
				CmdID: "connect-invalid", Kind: routesync.CmdConnect, SID: sid,
				Profile: string(types.ProfileE2B), APISecretFingerprint: strings.Repeat("a", 64),
				Cluster:        &routesync.ClusterSandboxContext{Group: "group-a", RouteKey: "route-a", StableID: "stable"},
				MigrationToken: "kmt1.invalid",
			})
			if ack.Status != routesync.AckRejected || !strings.Contains(ack.Reason, "valid sandbox id") {
				t.Fatalf("invalid SID %q ack = %+v", sid, ack)
			}
		})
	}
}

type clusterConnectFixture struct {
	groupAPIKey  string
	groupVersion int64
	o            *Orchestrator
	dbPath       string
	pair         store.KeyPair
	fingerprint  string
	source       *types.Sandbox
	token        string
	launcher     *countingLauncher
}

func startClusterConnectLauncher(t *testing.T, o *Orchestrator) *countingLauncher {
	t.Helper()
	// Restore launch now assigns the exact runner before task-local snapshot
	// preparation and host network attach. Model that runner handshake instead
	// of relying on the removed conductor-side pre-assignment snapshot probe.
	o.cfg.Units.Runner = "sandbox-runner@.service"
	lc := &countingLauncher{orch: o}
	o.lc = lc
	o.runnerPool = newRunPools(runKindSandbox, o.cfg.Units.RunnerPoolConfigs(), o.cfg.Units.PoolWaitDuration(), o.cfg.Paths.RunRoot, lc, &o.runs, o.log)
	poolCtx, stopPool := context.WithCancel(context.Background())
	t.Cleanup(stopPool)
	if err := o.runnerPool.Start(poolCtx); err != nil {
		t.Fatal(err)
	}
	return lc
}

func newClusterConnectFixture(t *testing.T) *clusterConnectFixture {
	t.Helper()
	dir := shortOrchestratorTestDir(t)
	dbPath := filepath.Join(dir, "node.db")
	o := migrationOrchestrator(t, dir, []byte("cluster-runtime"))
	// migrationOrchestrator intentionally builds a minimal Config without loading
	// defaults; provide the one network value needed for the async-resume probe to
	// reach the blocking vswitch instead of failing CIDR validation first.
	o.cfg.Sandbox.Network.E2B.InnerIP = "169.254.0.21/30"
	lc := startClusterConnectLauncher(t, o)
	pair := store.KeyPair{
		ManifestKey: strings.Repeat("6", 64),
	}
	pair.APISecret = deriveTestAPISecret(t, pair.ManifestKey)
	if _, err := o.st.AddKeyPair(context.Background(), pair, "", 0, ""); err != nil {
		t.Fatal(err)
	}
	fingerprint, err := store.APISecretHash(pair.APISecret)
	if err != nil {
		t.Fatal(err)
	}
	source := migrationSandbox(t, dir, "stable-g0", pair.ManifestKey, "manifest://"+strings.Repeat("b", 64))
	source.StableIDValue = "stable"
	source.CreatedUnix = 1_700_000_000
	source.DeadlineUnix = 1_900_000_000
	source.Env = map[string]string{"SOURCE": "stable-g0"}
	source.Metadata = map[string]string{"portable": "yes"}
	if err := materializeSandboxCredentials(source, sandboxcfg.Credentials{
		ServiceSecret:   strings.Repeat("3", 64),
		EnvdAccessToken: "source-envd", TrafficAccessToken: "source-traffic",
	}); err != nil {
		t.Fatal(err)
	}
	token, err := o.mintSandboxToken(source, source.ResumeSource)
	if err != nil {
		t.Fatal(err)
	}
	groupAPIKey, groupVersion := clusterGroupFixture(t, o, fingerprint, "/tenant/workloads")
	return &clusterConnectFixture{o: o, dbPath: dbPath, pair: pair, fingerprint: fingerprint, source: source, token: token, launcher: lc, groupAPIKey: groupAPIKey, groupVersion: groupVersion}
}

func (f *clusterConnectFixture) command(targetID, token string) *routesync.Command {
	return &routesync.Command{
		GroupAPIKey: f.groupAPIKey, ExpectedGroupVersion: f.groupVersion,
		CmdID: "connect-" + targetID, Kind: routesync.CmdConnect, SID: targetID,
		Profile: string(f.source.Profile), APISecretFingerprint: f.fingerprint,
		Cluster: &routesync.ClusterSandboxContext{
			Group: "/tenant/workloads", RouteKey: "route-stable", StableID: f.source.StableID(),
		},
		MigrationToken: token,
	}
}

func cloneClusterMigrationSource(source *types.Sandbox) *types.Sandbox {
	clone := *source
	clone.Env = copyClusterConnectStringMap(source.Env)
	clone.Metadata = copyClusterConnectStringMap(source.Metadata)
	return &clone
}

func copyClusterConnectStringMap(source map[string]string) map[string]string {
	if source == nil {
		return nil
	}
	clone := make(map[string]string, len(source))
	for key, value := range source {
		clone[key] = value
	}
	return clone
}

type clusterMigrationSignature struct {
	Created     int64
	Metadata    map[string]string
	Credentials migrationCredentials
}

func clusterMigrationSignatureOf(sb *types.Sandbox) clusterMigrationSignature {
	if sb == nil {
		return clusterMigrationSignature{}
	}
	return clusterMigrationSignature{
		Created: sb.CreatedUnix, Metadata: sb.Metadata, Credentials: sandboxCredentials(sb),
	}
}

type blockingClusterConnectVS struct {
	started  chan struct{}
	returned chan struct{}
	once     sync.Once
}

func (v *blockingClusterConnectVS) Attach(ctx context.Context, _ vswitch.AttachReq) (*vswitch.Port, error) {
	v.once.Do(func() { close(v.started) })
	<-ctx.Done()
	close(v.returned)
	return nil, ctx.Err()
}

func (*blockingClusterConnectVS) Detach(context.Context, string) error { return nil }
func (*blockingClusterConnectVS) TapFD(string) vswitch.TapFD           { return vswitch.TapFD{} }

type failingClusterConnectVS struct {
	attempted chan struct{}
}

func (v *failingClusterConnectVS) Attach(context.Context, vswitch.AttachReq) (*vswitch.Port, error) {
	v.attempted <- struct{}{}
	return nil, errors.New("forced cluster resume failure")
}

func (*failingClusterConnectVS) Detach(context.Context, string) error { return nil }
func (*failingClusterConnectVS) TapFD(string) vswitch.TapFD           { return vswitch.TapFD{} }
