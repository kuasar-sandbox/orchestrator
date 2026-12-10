package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/orchestrator/internal/sandboxcfg"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/layerlimit"
)

type layerLimitCore struct {
	Core
	failure error
}

func (c *layerLimitCore) Pause(context.Context, string, string, sandboxcfg.CaptureRequest) (string, error) {
	return "", c.failure
}
func (c *layerLimitCore) ExportSandbox(context.Context, string, string, bool, bool, string) (types.ExportResult, error) {
	return types.ExportResult{}, c.failure
}
func TestLayerLimitHTTPContract(t *testing.T) {
	for _, path := range []string{"/sandboxes/sid/pause", "/sandboxes/sid/export"} {
		for _, typed := range []bool{false, true} {
			err := errors.New(layerlimit.ErrExceeded.Error())
			if typed {
				err = fmt.Errorf("private/path: %w", layerlimit.ErrExceeded)
			}
			h, key := newMigrationTestHandler(t, &layerLimitCore{failure: err})
			r := migrationRequest(t, h, key, http.MethodPost, path, strings.NewReader(`{}`), nil)
			var body map[string]string
			if e := json.Unmarshal(r.Body.Bytes(), &body); e != nil {
				t.Fatal(e)
			}
			if typed {
				if r.Code != 409 || len(body) != 2 || body["code"] != layerlimit.Code || body["message"] != layerlimit.ErrExceeded.Error() {
					t.Fatalf("typed=%d %s", r.Code, r.Body)
				}
			} else {
				if r.Code != 500 || len(body) != 1 || body["message"] != "internal error" {
					t.Fatalf("ordinary=%d %s", r.Code, r.Body)
				}
			}
		}
	}
}
