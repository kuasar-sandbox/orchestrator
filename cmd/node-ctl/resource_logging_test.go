package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	publicconfig "github.com/kuasar-sandbox/orchestrator/config"
	"github.com/kuasar-sandbox/orchestrator/internal/conductorapp"
)

func TestBuiltInConductorResourceLogLevel(t *testing.T) {
	t.Setenv("NODE_CONFIG_ENCRYPTION_KEY", "0000000000000000000000000000000000000000000000000000000000000000")
	originalRun := runConductorApp
	t.Cleanup(func() { runConductorApp = originalRun })
	for _, tc := range []struct {
		name    string
		minimum slog.Level
	}{
		{"debug", slog.LevelDebug},
		{"error", slog.LevelError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			directory := t.TempDir()
			database := filepath.Join(directory, "must-not-exist.db")
			configPath := filepath.Join(directory, "conductor.yaml")
			body := fmt.Sprintf("api: {domain: logging.test}\npaths:\n  db_path: %s\nsandbox:\n  boot: {kernel: /kernel, runtime: /runtime}\nresource_listen:\n  log_level: %s\n", database, tc.name)
			if err := os.WriteFile(configPath, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			stopBeforeCore := errors.New("stop before core")
			called := false
			cliLogger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelInfo}))
			runConductorApp = func(ctx context.Context, _ *publicconfig.Conductor, _ string, runtime *conductorapp.Runtime) error {
				called = true
				if runtime.Logger == cliLogger || runtime.ResourceLogger == cliLogger {
					t.Fatal("CLI error logger overrides configured runtime loggers")
				}
				for _, level := range []slog.Level{slog.LevelDebug, slog.LevelInfo, slog.LevelWarn, slog.LevelError} {
					if got := runtime.ResourceLogger.Enabled(ctx, level); got != (level >= tc.minimum) {
						t.Errorf("resource log level %s enabled = %t", level, got)
					}
					if got := runtime.Logger.Enabled(ctx, level); got != (level >= slog.LevelInfo) {
						t.Errorf("conductor log level %s enabled = %t", level, got)
					}
				}
				return stopBeforeCore
			}
			err := conductorCmd([]string{"serve", "--config", configPath}, cliLogger)
			if !called || !errors.Is(err, stopBeforeCore) {
				t.Fatalf("conductor command called core = %t, error = %v", called, err)
			}
			if _, err := os.Stat(database); !os.IsNotExist(err) {
				t.Fatalf("runtime assembly touched database: %v", err)
			}
		})
	}
}
