package main

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/clustercfg"
	"github.com/kuasar-sandbox/orchestrator/internal/clusterclient"
	"gopkg.in/yaml.v3"
)

func TestClusterRolesSurviveUnsupportedHUP(t *testing.T) {
	if role := os.Getenv("CLUSTER_HUP_TEST_ROLE"); role != "" {
		os.Args = []string{"cluster-ctl", role, "--config", os.Getenv("CLUSTER_HUP_TEST_CONFIG")}
		main()
		return
	}
	for _, role := range []string{"placer", "router"} {
		t.Run(role, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == clusterclient.MembershipPath {
					_ = json.NewEncoder(w).Encode(startupMembership())
					return
				}
				w.WriteHeader(http.StatusServiceUnavailable)
			}))
			defer srv.Close()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			listenAddress := listener.Addr().String()
			if err := listener.Close(); err != nil {
				t.Fatal(err)
			}
			var path string
			if role == "placer" {
				path = writeStartupConfig(t, srv.URL, func(cfg *clustercfg.PlacerConfig) { cfg.Placer.Listen = listenAddress })
			} else {
				cfg := clustercfg.DefaultRouter()
				cfg.Domain = "hup.test"
				cfg.Registry.Bootstrap = srv.URL
				cfg.Ingress.Listen = listenAddress
				cfg.MetricsListen = ""
				raw, err := yaml.Marshal(cfg)
				if err != nil {
					t.Fatal(err)
				}
				path = filepath.Join(t.TempDir(), "router.yaml")
				if err := os.WriteFile(path, raw, 0600); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			cmd := placerTestSubprocess(ctx, "-test.run=^TestClusterRolesSurviveUnsupportedHUP$")
			cmd.Env = append(os.Environ(), "CLUSTER_HUP_TEST_ROLE="+role, "CLUSTER_HUP_TEST_CONFIG="+path)
			pipe, err := cmd.StderrPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if cmd.ProcessState == nil {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
				}
			})
			scanner := bufio.NewScanner(pipe)
			awaitLog := func(want string) {
				t.Helper()
				for scanner.Scan() {
					if strings.Contains(scanner.Text(), want) {
						return
					}
				}
				t.Fatalf("%s exited before log %q: %v", role, want, scanner.Err())
			}
			awaitLog(`msg="cluster-ctl ` + role + `"`)
			client := &http.Client{Timeout: 2 * time.Second}
			for range 2 {
				if err := cmd.Process.Signal(syscall.SIGHUP); err != nil {
					t.Fatal(err)
				}
				// A response from the same role proves it still serves after HUP.
				response, err := client.Get("http://" + listenAddress + "/hup-probe")
				if err != nil {
					t.Fatalf("role stopped serving after SIGHUP: %v", err)
				}
				_ = response.Body.Close()
			}
			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			for scanner.Scan() {
			}
			if err := cmd.Wait(); err != nil {
				t.Fatalf("SIGTERM failed after SIGHUP: %v", err)
			}
		})
	}
}
