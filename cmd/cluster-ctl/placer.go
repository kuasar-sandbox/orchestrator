package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/clustercfg"
	"github.com/kuasar-sandbox/orchestrator/internal/clusterclient"
	"github.com/kuasar-sandbox/orchestrator/internal/membergroup"
	"github.com/kuasar-sandbox/orchestrator/internal/placer"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

// runPlacer maintains Node-owned Groups. "apply" runs the same input adapter
// once with explicit conditional updates, without starting a background writer.
func runPlacer(args []string, log *slog.Logger) error {
	apply := len(args) > 0 && args[0] == "apply"
	if apply {
		args = args[1:]
	}
	fs := flag.NewFlagSet("placer", flag.ExitOnError)
	cfgPath := fs.String("config", "/etc/cluster-ctl/placer.yaml", "config file")
	_ = fs.Parse(args)

	cfg, err := clustercfg.LoadPlacer(*cfgPath)
	if err != nil {
		return err
	}
	if len(cfg.ImportGroups) == 0 {
		return fmt.Errorf("placer: at least one import_groups source is required")
	}
	// Validate local address syntax without binding or resolving a remote host.
	if !strings.HasPrefix(cfg.Placer.Listen, "/") {
		_, port, err := net.SplitHostPort(cfg.Placer.Listen)
		if err != nil {
			return fmt.Errorf("placer listen: %w", err)
		}
		if _, err := net.DefaultResolver.LookupPort(context.Background(), "tcp", port); err != nil {
			return fmt.Errorf("placer listen: %w", err)
		}
	}
	groupInputs, err := placer.NewConfiguredGroupInputs(cfg.ImportGroups)
	if err != nil {
		return err
	}
	memberlistTLS, err := membergroupTLSConfig(cfg.Placer.TLS)
	if err != nil {
		return fmt.Errorf("placer memberlist tls: %w", err)
	}
	var serverTLS *tls.Config
	if cfg.Placer.TLS.Enabled() && !strings.HasPrefix(cfg.Placer.Listen, "/") {
		serverTLS, err = cfg.Placer.TLS.ServerConfig()
		if err != nil {
			return fmt.Errorf("placer server tls: %w", err)
		}
	}
	registryAddr := cfg.Registry.Bootstrap
	if !strings.HasPrefix(registryAddr, "/") && strings.Contains(registryAddr, "://") && !strings.HasPrefix(registryAddr, "http://") && !strings.HasPrefix(registryAddr, "https://") {
		return fmt.Errorf("placer: unsupported registry bootstrap scheme")
	}

	// registry mTLS to dial when remote; a UDS endpoint stays plain.
	var registryTLS *tls.Config
	if endpointServerName(registryAddr) != "" && cfg.Registry.TLS.Enabled() {
		if registryTLS, err = cfg.Registry.TLS.ClientConfig(endpointServerName(registryAddr)); err != nil {
			return fmt.Errorf("placer: registry tls: %w", err)
		}
	}

	// This role applies configuration at startup; SIGHUP must not stop it.
	signal.Ignore(syscall.SIGHUP)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if apply {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
	}
	regClient, err := clusterclient.NewRegistry(registryAddr, registryTLS)
	if err != nil {
		return err
	}
	eps, err := waitPlacerMembership(ctx, regClient, log, 2*time.Second, 200*time.Millisecond, 5*time.Second)
	if err != nil {
		if ctx.Err() != nil && !apply {
			return nil
		}
		return err
	}
	if len(eps) == 0 {
		return fmt.Errorf("placer: registry membership has no members")
	}
	nodeListEps, err := regClient.NodeListEndpoints(ctx)
	if err != nil {
		return err
	}
	activeLabel, err := regClient.ActiveLabel(ctx)
	if err != nil {
		return err
	}
	links := registryLinks(eps)
	svc := placer.NewRemoteLinksWithImports(links, groupInputs.Sources, cfg.Placement, log)
	svc.SetNodeListLinksForLabel(ctx, registryLinks(nodeListEps), activeLabel)
	svc.SetPlacerLinkResolver(newPlacerLinkResolver(regClient))
	svc.SetPlacerLinkRefresher(regClient.Refresh)
	if apply {
		svc.SetImportSourceOwnerSource(fmt.Sprintf("%s-apply-%d", cfg.Placer.ID, time.Now().UnixNano()), nil)
		applyCtx := ctx
		svc.StartNodeView(applyCtx)
		go runPlacerRegistryLinks(applyCtx, regClient, svc, log)
		poll := time.NewTicker(50 * time.Millisecond)
		defer poll.Stop()
		for !svc.Ready() {
			select {
			case <-applyCtx.Done():
				return applyCtx.Err()
			case <-poll.C:
			}
		}
		encoder := json.NewEncoder(os.Stdout)
		var outputErr error
		err := svc.Apply(applyCtx, func(result placer.ImportResult) {
			if outputErr == nil {
				outputErr = encoder.Encode(result)
			}
		})
		if outputErr != nil {
			return outputErr
		}
		return err
	}
	memberHub := membergroup.NewHub()
	placerGroup, err := membergroup.New(membergroup.Options{
		Label: cfg.Placer.MemberlistLabel, Name: cfg.Placer.ID, Hub: memberHub, Log: log,
		TLSConfig: memberlistTLS,
		Meta: membergroup.Meta{
			Role: membergroup.RolePlacer, ID: cfg.Placer.ID, Advertise: cfg.Placer.Advertise,
		},
	})
	if err != nil {
		return err
	}
	defer placerGroup.Shutdown()
	svc.SetImportSourceOwnerSource(cfg.Placer.ID, func() []string {
		if err := regClient.Refresh(ctx); err != nil {
			return []string{cfg.Placer.ID}
		}
		label, err := regClient.ActiveLabel(ctx)
		if err != nil {
			return []string{cfg.Placer.ID}
		}
		metas := placerGroup.ReadyPlacers(label)
		ids := make([]string, 0, len(metas))
		for _, meta := range metas {
			if meta.ID != "" {
				ids = append(ids, meta.ID)
			}
		}
		if len(ids) == 0 {
			ids = append(ids, cfg.Placer.ID)
		}
		return ids
	})
	mux := http.NewServeMux()
	memberHub.Mount(mux)
	// Bind only after bootstrap succeeds; use the materials loaded before waiting.
	ln, err := listenLink(cfg.Placer.Listen)
	if err != nil {
		return fmt.Errorf("cluster: placer listen %s: %w", cfg.Placer.Listen, err)
	}
	server := &http.Server{Handler: h2c.NewHandler(mux, &http2.Server{})}
	if serverTLS != nil {
		server = &http.Server{Handler: mux, TLSConfig: serverTLS}
	}
	httpServer := &clusterHTTPServer{name: "placer", addr: cfg.Placer.Listen, useTLS: serverTLS != nil, server: server, listener: ln}
	errCh := make(chan error, 1)
	go func() {
		errCh <- httpServer.Serve(ctx, log)
	}()
	svc.Start(ctx)
	go runPlacerRegistryLinks(ctx, regClient, svc, log)
	go runPlacerMemberMeta(ctx, placerGroup, svc, regClient, cfg.Placer.Advertise, log)
	go svc.RegisterLoop(ctx, cfg.Placer.ID, cfg.Placer.Advertise, cfg.Placer.MemberlistLabel)
	log.Info("cluster-ctl placer", "registry", registryAddr, "registry_members", len(links), "registry_tls", registryTLS != nil,
		"group_sources", len(cfg.ImportGroups),
		"shuffle_rules", len(cfg.Placement.ShuffleSharding))
	select {
	case <-ctx.Done():
		return nil
	case err := <-errCh:
		return err
	}
}

func runPlacerMemberMeta(ctx context.Context, group *membergroup.Group, svc *placer.Service, regClient *clusterclient.Registry, advertise string, log *slog.Logger) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	update := func() {
		label := ""
		ready := false
		if err := regClient.Refresh(ctx); err != nil {
			log.Warn("placer: memberlist ready label", "err", err)
		} else if got, err := regClient.ActiveLabel(ctx); err != nil {
			log.Warn("placer: memberlist active label", "err", err)
		} else {
			label = got
			ready = svc.ReadyForLabel(label)
		}
		if err := group.UpdateMeta(membergroup.Meta{
			Role: membergroup.RolePlacer, ID: group.Name(), Advertise: advertise,
			Ready: ready, ReadyLabel: label,
		}); err != nil {
			log.Debug("placer: memberlist meta update", "err", err)
		}
	}
	update()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			update()
		}
	}
}

func runPlacerRegistryLinks(ctx context.Context, regClient *clusterclient.Registry, svc *placer.Service, log *slog.Logger) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	refresh := func() bool {
		if err := regClient.Refresh(ctx); err != nil {
			if ctx.Err() != nil {
				return false
			}
			log.Warn("placer: membership refresh", "err", err)
			return true
		}
		eps, err := regClient.OwnerEndpoints(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return false
			}
			log.Warn("placer: owner endpoints", "err", err)
			return true
		}
		nodeListEps, err := regClient.NodeListEndpoints(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return false
			}
			log.Warn("placer: node_list endpoints", "err", err)
			return true
		}
		label, err := regClient.ActiveLabel(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return false
			}
			log.Warn("placer: active label", "err", err)
			return true
		}
		svc.SetRegistryLinks(ctx, registryLinks(eps))
		svc.SetNodeListLinksForLabel(ctx, registryLinks(nodeListEps), label)
		return true
	}
	if !refresh() {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if !refresh() {
				return
			}
		}
	}
}

func newPlacerLinkResolver(regClient *clusterclient.Registry) func(context.Context, string) ([]placer.RegistryLink, error) {
	return func(ctx context.Context, recordKey string) ([]placer.RegistryLink, error) {
		eps, err := regClient.PlacerLinkEndpoints(ctx, recordKey)
		if err != nil {
			return nil, err
		}
		return registryLinks(eps), nil
	}
}

func registryLinks(eps []clusterclient.Endpoint) []placer.RegistryLink {
	links := make([]placer.RegistryLink, 0, len(eps))
	for _, ep := range eps {
		links = append(links, placer.RegistryLink{Name: ep.MemberID, BaseURL: ep.BaseURL, Client: ep.Client})
	}
	return links
}
