package conductorapp

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	publicconfig "github.com/kuasar-sandbox/orchestrator/config"
)

func TestResourceLogLevel(t *testing.T) {
	for _, tc := range []struct {
		level   string
		minimum slog.Level
	}{
		{"", slog.LevelInfo}, {"debug", slog.LevelDebug}, {"info", slog.LevelInfo},
		{"warn", slog.LevelWarn}, {"error", slog.LevelError}, {"DEBUG", slog.LevelDebug},
	} {
		t.Run(tc.level, func(t *testing.T) {
			cfg := &publicconfig.Conductor{
				EncryptionKey:  strings.Repeat("2", 64),
				ResourceListen: &publicconfig.ResourceListenConfig{Enabled: true, LogLevel: tc.level},
			}
			runtime, err := ResolveRuntime(context.Background(), cfg, Bindings{})
			if err != nil {
				t.Fatal(err)
			}
			for _, level := range []slog.Level{slog.LevelDebug, slog.LevelInfo, slog.LevelWarn, slog.LevelError} {
				if got := runtime.ResourceLogger.Enabled(context.Background(), level); got != (level >= tc.minimum) {
					t.Fatalf("resource %s enabled=%v, minimum=%s", level, got, tc.minimum)
				}
				if got := runtime.Logger.Enabled(context.Background(), level); got != (level >= slog.LevelInfo) {
					t.Fatalf("conductor level changed with resource override: %s enabled=%v", level, got)
				}
			}
		})
	}
}

func TestResourceLogLevelRejectsInvalidBeforeProviders(t *testing.T) {
	for _, custom := range []bool{false, true} {
		cfg := &publicconfig.Conductor{ResourceListen: &publicconfig.ResourceListenConfig{LogLevel: "verbose"}}
		called := false
		bindings := Bindings{EncryptionKeys: func(context.Context) ([][]byte, error) {
			called = true
			return [][]byte{make([]byte, 32)}, nil
		}}
		if custom {
			bindings.Logger = slog.Default()
		}
		_, err := ResolveRuntime(context.Background(), cfg, bindings)
		if err == nil || !strings.Contains(err.Error(), "resource_listen.log_level") || called {
			t.Fatalf("invalid level: error=%v provider_called=%v custom=%v", err, called, custom)
		}
	}
}

func TestResourceLogLevelCustomLoggerPriority(t *testing.T) {
	for _, tc := range []struct {
		configured string
		custom     slog.Level
	}{
		{"debug", slog.LevelError}, {"error", slog.LevelDebug},
	} {
		t.Run(tc.configured, func(t *testing.T) {
			var output bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&output, &slog.HandlerOptions{Level: tc.custom})).With("caller", "custom-app")
			cfg := &publicconfig.Conductor{EncryptionKey: strings.Repeat("3", 64), ResourceListen: &publicconfig.ResourceListenConfig{LogLevel: tc.configured}}
			runtime, err := ResolveRuntime(context.Background(), cfg, Bindings{Logger: logger})
			if err != nil {
				t.Fatal(err)
			}
			if runtime.Logger != logger || runtime.ResourceLogger != logger {
				t.Fatal("custom logger was replaced")
			}
			resource := runtime.ResourceLogger.With("component", "resource-controller").With("subsystem", "admission")
			resource.Debug("debug event")
			resource.Error("error event")
			got := output.String()
			if strings.Contains(got, "debug event") != (tc.custom <= slog.LevelDebug) {
				t.Fatalf("custom filter changed: %s", got)
			}
			for _, want := range []string{"error event", "caller=custom-app", "component=resource-controller", "subsystem=admission"} {
				if !strings.Contains(got, want) {
					t.Fatalf("missing %q: %s", want, got)
				}
			}
		})
	}
}
