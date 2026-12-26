package conductorapp

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	conductorextension "github.com/kuasar-sandbox/orchestrator/app/conductor/extension"
	publicconfig "github.com/kuasar-sandbox/orchestrator/config"
	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/appnet"
	"github.com/kuasar-sandbox/orchestrator/internal/conductorext"
	"github.com/kuasar-sandbox/orchestrator/internal/configresolve"
	"github.com/kuasar-sandbox/orchestrator/internal/configsock"
	"github.com/kuasar-sandbox/orchestrator/internal/difftemplate"
	"github.com/kuasar-sandbox/orchestrator/internal/launcher"
	"github.com/kuasar-sandbox/orchestrator/internal/metrics"
	"github.com/kuasar-sandbox/orchestrator/internal/nodectl"
	"github.com/kuasar-sandbox/orchestrator/internal/nodelink"
	"github.com/kuasar-sandbox/orchestrator/internal/nodepath"
	"github.com/kuasar-sandbox/orchestrator/internal/orch"
	"github.com/kuasar-sandbox/orchestrator/internal/reflocation"
	"github.com/kuasar-sandbox/orchestrator/internal/routesync"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/vswitch"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandbox"
)

// Run assembles and serves the conductor using a frozen declarative config,
// exact node-ctl executable path, and already resolved process runtime. Built-in
// node-ctl and custom conductor Apps enter this same function.
func Run(parent context.Context, cfg *publicconfig.Conductor, nodeCtlExecutable string, runtime *Runtime) error {
	if cfg == nil || runtime == nil || runtime.Logger == nil || runtime.SecretBox == nil {
		return fmt.Errorf("conductor app: unresolved startup state")
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	logger := runtime.Logger
	executables := configresolve.ExecutablesForNodeCtl(nodeCtlExecutable)

	var resolvedResources *nodectl.Resolved
	var err error
	if cfg.ResourceListen != nil && cfg.ResourceListen.Enabled {
		resolvedResources, err = nodectl.Resolve(cfg.ResourceListen)
		if err != nil {
			return fmt.Errorf("resource_listen: %w", err)
		}
	}

	storage, err := store.Open(cfg.Paths.DBPath, runtime.SecretBox)
	if err != nil {
		cancel()
		return err
	}
	defer storage.Close()
	if err := os.Chmod(cfg.Paths.DBPath, 0o600); err != nil {
		logger.Warn("chmod db", "err", err)
	}

	// The bus connection must outlive request cancellation: deferred launch
	// rollback still stops and verifies exact units before lifecycle.Close.
	// D-Bus binds the connection lifetime to this context, not just dialing.
	lifecycle, err := launcher.NewSystemd(context.WithoutCancel(ctx))
	if err != nil {
		cancel()
		return err
	}
	defer lifecycle.Close()

	plugins := configsock.NewRegistry()
	mx := metrics.New()
	core := orch.NewResolved(cfg, storage, lifecycle, vswitch.New(
		executables.ConnectorCtl(),
		cfg.Sandbox.Network.Switch,
		vswitch.WithTapFDSocket(cfg.Sandbox.Network.TapFDSocket),
	), runtime.Files, logger)
	if err := core.RestoreMaintenance(ctx); err != nil {
		return fmt.Errorf("restore maintenance: %w", err)
	}
	core.SetExecutables(executables)
	core.SetMetrics(mx)
	core.SetLifecycleContext(ctx)
	stopHostObservations := core.StartHostObservations(ctx, logger)
	defer stopHostObservations()
	core.SetProxyRouteBarrierCoordinator(plugins)
	if resolvedResources != nil {
		core.SetResourceControllerSocketIdentity(resolvedResources.SocketIdentity)
	}
	defer func() {
		cancel()
		if err := core.DrainBuilds(context.Background()); err != nil {
			logger.Error("drain builder executions", "err", err)
		}
		if err := core.DrainLaunches(context.Background()); err != nil {
			logger.Error("drain sandbox launches", "err", err)
		}
		if err := core.DrainSandboxDeletes(context.Background()); err != nil {
			logger.Error("drain sandbox delete finalizers", "err", err)
		}
		if err := core.DrainPauses(context.Background()); err != nil {
			logger.Error("drain accepted sandbox operations", "err", err)
		}
	}()
	startedExtension, err := startExtension(ctx, runtime, storage, core)
	if err != nil {
		return err
	}
	apiHandler := newAPIHandler(cfg, core, logger, plugins.TelemetryAPI())
	if startedExtension != nil && startedExtension.api != nil {
		apiHandler, err = wrapExtensionAPI(startedExtension.api, apiHandler)
		if err != nil {
			return err
		}
	}
	apiHandler = configsock.GuardWrites(core, apiHandler)
	if err := core.RestoreRunPoolIdentities(ctx); err != nil {
		return fmt.Errorf("restore run pool identities: %w", err)
	}
	if err := core.InstallUnits(ctx); err != nil {
		return err
	}
	stopLive, err := core.StartLiveService(ctx)
	if err != nil {
		return fmt.Errorf("start Live service: %w", err)
	}
	defer stopLive()
	if err := core.ReconcileSandboxes(ctx); err != nil {
		return fmt.Errorf("reconcile sandboxes: %w", err)
	}

	if cfg.ResourceListen != nil && cfg.ResourceListen.Enabled {
		resourceLogger := runtime.ResourceLogger
		if resourceLogger == nil {
			resourceLogger = logger
		}
		probe, err := StartResourceController(ctx, cfg.ResourceListen, resolvedResources, nodepath.SandboxRunRoot(cfg.Paths.RunRoot), resourceLogger, core)
		if err != nil {
			return fmt.Errorf("resource_listen: %w", err)
		}
		core.SetResourceProbe(probe)
		if p, ok := probe.(ResourceProbe); ok {
			nodeID := cfg.Cluster.NodeID
			if nodeID == "" {
				nodeID, _ = os.Hostname()
			}
			go runHostResourceMetrics(ctx, p.state, nodeID, logger)
		}
		if provider, ok := probe.(orch.SandboxResourceProvider); ok {
			core.SetSandboxResourceProvider(provider)
		}
	}

	var startNodeLink func()
	if cfg.Cluster.NodeLink.Endpoint != "" {
		nodeID := cfg.Cluster.NodeID
		if nodeID == "" {
			nodeID, _ = os.Hostname()
		}
		registryAddress := cfg.Cluster.NodeLink.Endpoint
		heartbeatInterval := 10 * time.Second
		if cfg.Cluster.HeartbeatInterval != "" {
			if duration, err := time.ParseDuration(cfg.Cluster.HeartbeatInterval); err == nil {
				heartbeatInterval = duration
			}
		}
		capacity, registrationCapacity, executionCapacity, runtimeDigest := core.ClusterNodeInfo()
		labels := orch.RuntimeLabels(cfg.Cluster.Labels, cfg.Sandbox.Boot.Runtime, cfg.Cluster.RuntimeBundle.Patterns(), func(path string, err error) {
			logger.Warn("omit invalid local runtime from Node labels", "path", path, "err", err)
		})
		nodeClient := nodelink.NewWithEndpoint(
			registryAddress,
			func(dialCtx context.Context, endpoint string) (net.Conn, error) {
				if strings.HasPrefix(endpoint, "http://") || strings.HasPrefix(endpoint, "https://") {
					if request, err := http.NewRequest(http.MethodGet, endpoint, nil); err == nil && request.URL.Host != "" {
						endpoint = request.URL.Host
					}
				}
				if strings.HasPrefix(endpoint, "/") {
					return (&net.Dialer{}).DialContext(dialCtx, "unix", endpoint)
				}
				return (&net.Dialer{}).DialContext(dialCtx, "tcp", endpoint)
			},
			routesync.NodeRegister{
				NodeID: nodeID, Labels: labels,
				APIEndpoint: cfg.Cluster.APIEndpoint, DataEndpoint: cfg.Cluster.DataEndpoint,
				Capacity: capacity, BuildRegistrationCapacity: registrationCapacity,
				BuildExecutionCapacity: executionCapacity, RuntimeDigest: runtimeDigest,
			},
			core, heartbeatInterval, runtime.NodeLinkTLS, logger, true,
		)
		startNodeLink = func() {
			go nodeClient.Run(ctx)
			logger.Info("node-ctl conductor: node-link to cluster registry", "registry", registryAddress, "node_id", nodeID)
		}
	}

	core.SetSandboxTrafficProvider(&ExternalTrafficProvider{Plugins: plugins})
	if startedExtension != nil {
		// Publish immutable provider wiring before extension goroutines can
		// enter the native reader. Start itself must never wait for startup.
		close(startedExtension.statsReady)
	}
	// The local socket is needed during Build recovery. Wait until the API
	// listener is bound before an admin can authorize shutdown or resume.
	maintenanceReady := make(chan struct{})
	configServer := configsock.New(cfg.Paths.ConfigSocket, configsock.Deps{
		MaintenanceReady: maintenanceReady, MaintenanceAdmin: core,
		Provider: core, Admin: core, MMDSRouteSecretAdmin: core, GuestHold: core, BuilderAdmissionAdmin: core, BuilderActionAdmin: core, ResourcePressureAdmin: core,
		MaxMMDSRouteSecretValueBytes: cfg.MMDS.Routes.MaxSecretValueBytes,
		API:                          apiHandler, AdminPidfile: cfg.Paths.AdminPidfile,
		RouteSource: core, Plugins: plugins, PluginPidfile: cfg.Paths.PluginPidfile,
		Stats: core,
	}, logger)
	configReady := make(chan struct{})
	configDone := make(chan error, 1)
	go func() {
		err := configServer.ServeReady(ctx, configReady)
		if err != nil {
			logger.Error("config-socket", "err", err)
		}
		configDone <- err
	}()
	select {
	case <-configReady:
	case err := <-configDone:
		if err == nil {
			return fmt.Errorf("config-socket stopped before becoming ready")
		}
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := core.ReconcileBuilds(ctx); err != nil {
		return fmt.Errorf("reconcile builds: %w", err)
	}
	go core.Reaper(ctx, 5*time.Second)
	go core.RunIdleScheduler(ctx)
	if err := core.StartRunPools(ctx); err != nil {
		return err
	}
	go core.RunMemoryPressure(ctx)
	go core.BuildPool(ctx, 2*time.Second)
	if startNodeLink != nil {
		startNodeLink()
	}

	if cfg.Proxy.MetricsListen != "" {
		go appnet.ServeMetrics(ctx, cfg.Proxy.MetricsListen, mx, logger)
	}

	if runtime.APITLS == nil {
		logger.Info("serving plain HTTP API (dev): point E2B_API_URL at this listener")
	}
	listener, err := net.Listen("tcp", cfg.API.Listen)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.API.Listen, err)
	}
	logger.Info("node-ctl conductor serving API", "listen", cfg.API.Listen, "domain", cfg.API.Domain)
	close(maintenanceReady)
	return appnet.Serve(ctx, listener, apiHandler, runtime.APITLS)
}

type startedExtension struct {
	api        conductorextension.APIWrapper
	statsReady chan struct{}
}

type startupStatsReader struct {
	source conductorextension.StatsReader
	ready  <-chan struct{}
}

func (s startupStatsReader) ReadStats(ctx context.Context, request conductorextension.StatsRequest) ([]conductorextension.SandboxStats, error) {
	select {
	case <-s.ready:
		return s.source.ReadStats(ctx, request)
	default:
		return nil, api.ErrStatsUnavailable
	}
}

func startExtension(ctx context.Context, runtime *Runtime, storage *store.Store, core *orch.Orchestrator) (*startedExtension, error) {
	if runtime.Extension == nil {
		return nil, nil
	}
	ready := make(chan struct{})
	host, observer := conductorext.New(storage, startupStatsReader{source: core, ready: ready})
	core.SetExtensionObserver(observer)
	if err := runtime.Extension.Start(ctx, host); err != nil {
		return nil, fmt.Errorf("conductor extension start: %w", err)
	}
	// Optional capabilities are discovered only after Start succeeds and then
	// frozen for the process lifetime. They are not dynamic registrations.
	sandboxHook, _ := runtime.Extension.(conductorextension.SandboxHook)
	buildHook, _ := runtime.Extension.(conductorextension.BuildHook)
	apiWrapper, _ := runtime.Extension.(conductorextension.APIWrapper)
	core.SetExtensionHooks(sandboxHook, buildHook)
	return &startedExtension{api: apiWrapper, statsReady: ready}, nil
}

func wrapExtensionAPI(wrapper conductorextension.APIWrapper, next http.Handler) (http.Handler, error) {
	wrapped := wrapper.WrapAPI(next)
	if wrapped == nil {
		return nil, fmt.Errorf("conductor extension API wrapper returned nil")
	}
	return wrapped, nil
}

func newAPIHandler(cfg *publicconfig.Conductor, core api.Core, logger *slog.Logger, metricsProxy http.Handler) http.Handler {
	resources := api.Resources{
		VCPU:     configresolve.SandboxResources(cfg.Sandbox.Resources).Capacity.CPU,
		MemoryMB: cfg.Sandbox.Resources.MemoryMiB(), DiskMB: templateDiskMB(cfg.Sandbox.Boot.OverlayDiffTemplate, cfg.Checkpoint.Remote.RefLocationParent),
	}
	return api.New(core, cfg.API.Domain, resources, logger).WithMetricsProxy(metricsProxy).Handler()
}

func templateDiskMB(raw, parent string) int {
	diskMB := 0
	if ref, err := difftemplate.Normalize(raw); err == nil && ref != "" {
		parsed, err := rtconfig.ParseDiffTemplate(ref)
		if err != nil {
			return 0
		}
		var locations rtconfig.RefLocations
		if parsed.Ref.Location != "" {
			location, err := reflocation.Resolve(parent, parsed.Ref.Location)
			if err != nil {
				return 0
			}
			locations = rtconfig.RefLocations{parsed.Ref.Location: location.Path}
		}
		// This node-uniform projection has no tenant capability. Sources that
		// require one remain unknown; never borrow MANIFEST_KEY or report the
		// carrier's tar/ZIP length as filesystem capacity.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		size, err := sandbox.TemplateCapacity(ctx, ref, nil, locations)
		cancel()
		if err == nil {
			diskMB = int(size >> 20)
		}
	}
	return diskMB
}
