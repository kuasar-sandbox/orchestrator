package configsock

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"

	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
)

func TestBuildNetworkQoSOptionalFieldsUseV9(t *testing.T) {
	// Network policy adds optional resource fields to the existing v9 wire.
	// Both existing task entrypoints must continue accepting that version.
	for _, path := range []string{PathTaskBuildBootstrap, PathTaskBuildPrepare} {
		for _, configured := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/configured=%v", path, configured), func(t *testing.T) {
				pidFile := filepath.Join(t.TempDir(), "builder.pid")
				mustWrite(t, pidFile, strconv.Itoa(os.Getpid()))
				provider := resourceQoSPolicyProvider{stubProvider: stubProvider{pidFile: pidFile}}
				if configured {
					pps, zero := uint64(1000), uint64(0)
					provider.execution.Network = rtconfig.NetworkQoSConfig{Bandwidth: "100MiB", PPS: &pps}
					provider.target.Network = rtconfig.NetworkQoSConfig{Bandwidth: "0", PPS: &zero}
				}
				var request any = BuildTaskRequest{BuildID: "x", RunID: "br-test", Version: 9}
				if path == PathTaskBuildPrepare {
					request = BuildPrepareRequest{
						BuildID: "x", RunID: "br-test", Version: 9,
						Summary: ArtifactPrepareSummary{SchemaVersion: ArtifactPrepareSchemaVersion},
					}
				}
				raw, err := json.Marshal(request)
				if err != nil {
					t.Fatal(err)
				}
				req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(raw))
				req = req.WithContext(context.WithValue(req.Context(), peerPIDKey{}, os.Getpid()))
				response := httptest.NewRecorder()
				New("", Deps{Provider: provider}, slog.Default()).router().ServeHTTP(response, req)
				if response.Code != http.StatusOK {
					t.Fatalf("v9 request rejected: %d %s", response.Code, response.Body.String())
				}
				var out BuildPrepareResponse
				if err := json.Unmarshal(response.Body.Bytes(), &out); err != nil {
					t.Fatal(err)
				}
				if out.Error != "" || out.Final == nil ||
					!reflect.DeepEqual(out.Final.Resources.Network, provider.execution.Network) ||
					!reflect.DeepEqual(out.Final.SandboxResources.Network, provider.target.Network) {
					t.Fatalf("wire changed optional execution/target network policy: %+v", out)
				}
			})
		}
	}
}

func TestBuildNetworkQoSReadsResourcesWithoutNewFields(t *testing.T) {
	const legacy = `{"build_id":"old-build","resources":{"Capacity":{"CPU":2,"Memory":"2GiB"}},"sandbox_resources":{"Capacity":{"CPU":4,"Memory":"4GiB"}}}`
	var spec BuildSpec
	if err := json.Unmarshal([]byte(legacy), &spec); err != nil {
		t.Fatal(err)
	}
	if spec.Resources.Capacity.CPU != 2 || spec.SandboxResources.Capacity.CPU != 4 {
		t.Fatal("older capacity fields changed")
	}
	for _, resources := range []rtconfig.ResourcesConfig{spec.Resources, spec.SandboxResources} {
		limits, err := resources.Network.Limits()
		if err != nil || limits != (rtconfig.NetworkQoSLimits{}) {
			t.Fatalf("missing network fields must remain unrestricted: %+v, %v", limits, err)
		}
	}
}
