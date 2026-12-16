package api

import (
	"context"
	"fmt"

	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"github.com/kuasar-sandbox/orchestrator/internal/migrationtoken"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

type managedPublisherStub struct {
	retainedCheckpointCore
	last  LiveExportOptions
	calls int
}

func (c *managedPublisherStub) PublishCheckpoint(ctx context.Context, key, id string, req LiveExportOptions) (any, error) {
	c.last = req
	c.calls++
	if id != "sid" || key == "" {
		return nil, ErrNotFound
	}
	return struct{}{}, nil
}
func (c *managedPublisherStub) WithdrawCheckpoint(ctx context.Context, key, id, cid string) error {
	if key == "" || id != "sid" || cid != "saved" {
		return ErrNotFound
	}
	return nil
}
func TestLiveExportAdmission(t *testing.T) {
	c := new(managedPublisherStub)
	h, key := newMigrationTestHandler(t, c)
	const root = "/sandboxes/sid/export"
	const disk = "/sandboxes/sid/workspaces/export?name=work"
	for _, tc := range []struct {
		path, body string
		code       int
	}{
		{root, `{"live":true}`, 400},
		{root, `{"live":true,"checkpointID":"saved","keepSource":false}`, 400},
		{root, `{"live":true,"checkpointID":"saved","keepSource":null}`, 400},
		{root, `{"checkpointID":"saved","ttl":"5m"}`, 400},
		{root, `{"live":true,"live":false,"checkpointID":"saved"}`, 400},
		{root, `{"live":true,"checkpointID":"saved"}{}`, 400},
		{root, `{"live":true,"checkpointID":"saved","ttl":"1us"}`, 400},
		{disk, `{"checkpointID":"saved","maxSessions":1}`, 400},
		{disk, `{"checkpointID":"saved","live":true,"maxSessions":0}`, 400},
		{root, `{"live":true,"checkpointID":"saved"}`, 200},
		{root, `{"checkpointID":"saved","live":true,"keepSource":true,"toTemplate":true}`, 200},
		{disk, `{"checkpointID":"saved","live":true,"maxSessions":4,"ttl":"2m"}`, 200},
	} {
		r := migrationRequest(t, h, key, http.MethodPost, tc.path, strings.NewReader(tc.body), nil)
		if r.Code != tc.code || r.Code == 200 && r.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s -> %d %s", tc.body, r.Code, r.Body)
		}
	}
	if c.calls != 3 || c.last != (LiveExportOptions{CheckpointID: "saved", Disk: "work", TTL: 2 * time.Minute, MaxSessions: 4}) {
		t.Fatal(c.calls, c.last)
	}
	if r := migrationRequest(t, h, key, http.MethodDelete, "/sandboxes/sid/checkpoints/saved/live", nil, nil); r.Code != 204 {
		t.Fatal("withdraw", r.Code)
	}
}
func TestProtectedMigrationRejectsBeforeDeletion(t *testing.T) {
	c := &protectedAPI{}
	h, key := newMigrationTestHandler(t, c)
	r := migrationRequest(t, h, key, "POST", "/sandboxes/sid/export", strings.NewReader(`{"checkpointID":"saved"}`), nil)
	if r.Code != http.StatusConflict {
		t.Fatal(r.Code, r.Body)
	}
}

type protectedAPI struct{ Core }

func (*protectedAPI) ExportSandbox(context.Context, string, string, bool, bool, string) (types.ExportResult, error) {
	return types.ExportResult{}, types.ErrLiveProtected
}

func TestCreateLiveIncompatibleRuntime(t *testing.T) {
	c := &checkpointCoreStub{create: func(context.Context, CreateReq) (*types.Sandbox, error) {
		return nil, fmt.Errorf("private runtime path: %w", migrationtoken.ErrIncompatible)
	}}
	h, key := newMigrationTestHandler(t, c)
	route := livesource.Route{Address: "127.0.0.1:8000", ExportID: "50000000-0000-4000-8000-000000000000"}
	ref, err := route.Locator(manifest.RuntimeIdentity{Basename: "guest.bundle", Digest: strings.Repeat("b", 64)})
	if err != nil {
		t.Fatal(err)
	}
	id := types.TemplateID{Profile: types.ProfileBare, Kind: types.KindSnp, Ref: ref}
	r := migrationRequest(t, h, key, http.MethodPost, "/sandboxes", strings.NewReader(fmt.Sprintf(`{"templateID":%q}`, id.String())), nil)
	if r.Code != http.StatusConflict || r.Body.String() != "{\"message\":\"target environment incompatible\"}\n" {
		t.Fatal(r.Code, r.Body.String())
	}
}
