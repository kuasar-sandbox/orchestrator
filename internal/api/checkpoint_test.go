package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/orchestrator/internal/sandboxcfg"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

func TestPauseReturnsRetainedCheckpointID(t *testing.T) {
	core := &checkpointCoreStub{checkpointID: "capture-1", pause: func(_ context.Context, _, _ string, request sandboxcfg.CaptureRequest) error {
		if !request.Checkpoint || request.IfIdle || request.Kind != types.CaptureSandbox {
			t.Fatalf("request=%+v", request)
		}
		return nil
	}}
	handler, key := newMigrationTestHandler(t, core)
	response := migrationRequest(t, handler, key, http.MethodPost, "/sandboxes/sid/pause", strings.NewReader(`{"memory":false,"checkpoint":true}`), nil)
	var body map[string]string
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if response.Code != 200 || len(body) != 1 || body["checkpointID"] != "capture-1" {
		t.Fatalf("response=%d %+v", response.Code, body)
	}
}

type retainedCheckpointCore struct {
	Core
	exportID, deleteSID, deleteID string
	listSID, listKey              string
	checkpoints                   []CheckpointInfo
	listErr                       error
}

func (c *retainedCheckpointCore) ListCheckpoints(_ context.Context, key, sid string) ([]CheckpointInfo, error) {
	c.listSID, c.listKey = sid, key
	return c.checkpoints, c.listErr
}

func TestListCheckpoints(t *testing.T) {
	for _, tc := range []struct {
		name   string
		items  []CheckpointInfo
		err    error
		status int
		body   string
	}{
		{name: "empty", status: 200, body: `{"checkpoints":[]}`},
		{name: "captures", items: []CheckpointInfo{{CheckpointID: "disk", Memory: false}, {CheckpointID: "memory", Memory: true}}, status: 200, body: `{"checkpoints":[{"checkpointID":"disk","memory":false},{"checkpointID":"memory","memory":true}]}`},
		{name: "missing or foreign", err: ErrNotFound, status: 404},
		{name: "store failure", err: errors.New("database unavailable"), status: 500},
	} {
		t.Run(tc.name, func(t *testing.T) {
			core := &retainedCheckpointCore{checkpoints: tc.items, listErr: tc.err}
			handler, key := newMigrationTestHandler(t, core)
			response := migrationRequest(t, handler, key, http.MethodGet, "/sandboxes/sid/checkpoints", nil, nil)
			if response.Code != tc.status || core.listSID != "sid" || core.listKey != key {
				t.Fatalf("response=%d %s, identity=%s %s", response.Code, response.Body, core.listSID, core.listKey)
			}
			if tc.body != "" && (strings.TrimSpace(response.Body.String()) != tc.body || response.Header().Get("Cache-Control") != "no-store") {
				t.Fatalf("response=%s headers=%v", response.Body, response.Header())
			}
		})
	}
	core := &retainedCheckpointCore{}
	handler, _ := newMigrationTestHandler(t, core)
	response := migrationRequest(t, handler, "", http.MethodGet, "/sandboxes/sid/checkpoints", nil, nil)
	if response.Code != http.StatusUnauthorized || core.listSID != "" {
		t.Fatalf("unauthenticated list=%d", response.Code)
	}
}

func (c *retainedCheckpointCore) DeleteCheckpoint(_ context.Context, _ string, sid, id string) error {
	c.deleteSID, c.deleteID = sid, id
	return nil
}
func (c *retainedCheckpointCore) ExportSandbox(_ context.Context, _, _ string, _, _ bool, id string) (types.ExportResult, error) {
	c.exportID = id
	return types.ExportResult{}, ErrNotFound
}

func TestCheckpointEndpointSelectionAndDeletion(t *testing.T) {
	core := &retainedCheckpointCore{}
	handler, key := newMigrationTestHandler(t, core)
	response := migrationRequest(t, handler, key, http.MethodPost, "/sandboxes/sid/export", strings.NewReader(`{"checkpointID":"capture-1","toTemplate":true}`), nil)
	if response.Code != 404 || core.exportID != "capture-1" {
		t.Fatalf("export=%d %q", response.Code, core.exportID)
	}
	response = migrationRequest(t, handler, key, http.MethodDelete, "/sandboxes/sid/checkpoints/capture-1", nil, nil)
	if response.Code != 204 || core.deleteSID != "sid" || core.deleteID != "capture-1" {
		t.Fatalf("delete=%d %s %s", response.Code, core.deleteSID, core.deleteID)
	}
	core.exportID = ""
	response = migrationRequest(t, handler, key, http.MethodPost, "/sandboxes/sid/export", strings.NewReader(`{"checkpointID":123}`), nil)
	if response.Code != 400 || core.exportID != "" {
		t.Fatal("invalid checkpoint selector fell through to parent export")
	}
}
