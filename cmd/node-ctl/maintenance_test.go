package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/orchestrator/internal/config"
	"github.com/kuasar-sandbox/orchestrator/internal/configsock"
	"github.com/kuasar-sandbox/orchestrator/internal/orch"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
)

// Exercise the complete admin path including peer credentials, CLI JSON,
// conductor admission and SQLite persistence on a real control socket.
func TestMaintenanceAdminCLI(t *testing.T) {
	dir := t.TempDir()
	socket, pidfile := filepath.Join(dir, "ctl.sock"), filepath.Join(dir, "allow")
	st, err := store.Open(filepath.Join(dir, "node.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	core := orch.New(&config.Config{}, st, nil, nil, slog.Default())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := core.RestoreMaintenance(ctx); err != nil {
		t.Fatal(err)
	}
	recovered := make(chan struct{})
	server := configsock.New(socket, configsock.Deps{MaintenanceAdmin: core, MaintenanceReady: recovered, AdminPidfile: pidfile}, slog.Default())
	ready, done := make(chan struct{}), make(chan error, 1)
	go func() { done <- server.ServeReady(ctx, ready) }()
	select {
	case err := <-done:
		t.Fatal(err)
	case <-ready:
	}
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	t.Setenv("NODE_CTL_SOCKET", socket)
	var buf bytes.Buffer
	if err := maintenanceCmd([]string{"drain"}, &buf); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("unauthorized drain: %v", err)
	}
	if err := os.WriteFile(pidfile, fmt.Appendln(nil, os.Getpid()), 0600); err != nil {
		t.Fatal(err)
	}
	if err := maintenanceCmd([]string{"resume"}, &buf); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("resume before recovery: %v", err)
	}
	close(recovered)
	for _, payload := range []string{`{}`, `{"phase":"stop"}`, `{"phase":"running","phase":"sealed"}`, `{"phase":"draining","force":true}`} {
		code, _, err := udsDo(socket, http.MethodPut, configsock.PathAdminMaintenance, nil, json.RawMessage(payload))
		if err != nil || code != 400 {
			t.Fatalf("%s: HTTP %d, %v", payload, code, err)
		}
	}
	for _, test := range []struct {
		cmd, phase        string
		drained, conflict bool
	}{
		{"status", "running", false, false},
		{"seal", "running", false, true},
		{"drain", "draining", true, false},
		{"seal", "sealed", true, false},
		{"drain", "sealed", true, false},
		{"resume", "running", false, false},
	} {
		buf.Reset()
		err := maintenanceCmd([]string{test.cmd}, &buf)
		if (err != nil) != test.conflict || test.conflict && !errors.Is(err, configsock.ErrMaintenanceConflict) {
			t.Fatalf("%s: %v", test.cmd, err)
		}
		var v configsock.MaintenanceStatus
		if err := json.Unmarshal(buf.Bytes(), &v); err != nil || v.Phase != test.phase || v.Drained != test.drained {
			t.Fatalf("%s: %s, %v", test.cmd, buf.String(), err)
		}
	}
}
