package api

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

type timeoutInputCore struct {
	Core
	called string
	value  int
}

func (c *timeoutInputCore) Create(_ context.Context, req CreateReq) (*types.Sandbox, error) {
	c.called, c.value = "Create", req.TimeoutSec
	return &types.Sandbox{ID: "timeout-target", Profile: types.ProfileBare}, nil
}

func (c *timeoutInputCore) Connect(_ context.Context, _, _, _ string, options ConnectOptions) (*types.Sandbox, error) {
	c.called, c.value = "Connect", options.TimeoutSec
	return &types.Sandbox{ID: "timeout-target", Profile: types.ProfileBare}, nil
}

func (c *timeoutInputCore) SetTimeout(_ context.Context, _, _ string, seconds int) (bool, error) {
	c.called, c.value = "SetTimeout", seconds
	return true, nil
}

type timeoutMMDSInputCore struct{ *timeoutInputCore }

func (c *timeoutMMDSInputCore) ConnectWithMMDS(_ context.Context, _, _, _ string, options ConnectOptions, _ map[string]string, _ *string) (*types.Sandbox, error) {
	c.called, c.value = "ConnectWithMMDS", options.TimeoutSec
	return &types.Sandbox{ID: "timeout-target", Profile: types.ProfileBare}, nil
}

func TestTimeoutInputHTTPBoundsBeforeCore(t *testing.T) {
	for _, endpoint := range []struct {
		method string
		path   string
		status int
		mmds   bool
	}{
		{"Connect", "/sandboxes/timeout-target/connect", http.StatusOK, false},
		{"ConnectWithMMDS", "/sandboxes/timeout-target/connect", http.StatusOK, true},
		{"SetTimeout", "/sandboxes/timeout-target/timeout", http.StatusNoContent, false},
		{"Create", "/sandboxes", http.StatusCreated, false},
	} {
		for _, value := range []struct {
			text  string
			want  int
			valid bool
		}{
			{"-1", -1, endpoint.method == "Create"},
			{"0", 0, true},
			{"37", 37, true},
			{"9223372036", 9223372036, true},
			{"9223372037", 0, false},
			{"9223372036854775807", 0, false},
			{"9223372036854775808", 0, false},
		} {
			t.Run(endpoint.method+"/"+value.text, func(t *testing.T) {
				probe := &timeoutInputCore{}
				var core Core = probe
				if endpoint.mmds {
					core = &timeoutMMDSInputCore{probe}
				}
				handler, apiKey := newMigrationTestHandler(t, core)
				// Include an import token: rejection must precede any target
				// preparation, including the standalone MMDS import extension.
				headers := http.Header{MigrationTokenHeader: []string{"kmt1.opaque"}}
				response := migrationRequest(t, handler, apiKey, http.MethodPost, endpoint.path,
					strings.NewReader(fmt.Sprintf(`{"timeout":%s}`, value.text)), headers)
				if !value.valid {
					if response.Code != http.StatusBadRequest || probe.called != "" {
						t.Fatalf("invalid timeout: status=%d, called=%q, body=%s", response.Code, probe.called, response.Body.String())
					}
					return
				}
				if response.Code != endpoint.status || probe.called != endpoint.method || probe.value != value.want {
					t.Fatalf("valid timeout: status=%d, called=%q, value=%d, body=%s", response.Code, probe.called, probe.value, response.Body.String())
				}
			})
		}
	}
}
