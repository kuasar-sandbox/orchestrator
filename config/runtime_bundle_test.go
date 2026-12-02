package config

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestRuntimeBundleGlobDefaultsOverridesAndSerialization(t *testing.T) {
	for _, tt := range []struct {
		name string
		yaml string
		want []string
	}{
		{name: "omitted", yaml: "{}", want: []string{"*.bundle"}},
		{name: "null", yaml: "cluster: {runtime_bundle: {glob: null}}", want: []string{"*.bundle"}},
		{name: "empty", yaml: "cluster: {runtime_bundle: {glob: []}}", want: []string{}},
		{name: "custom", yaml: `cluster: {runtime_bundle: {glob: ["*.bundle", "*.bundle-*", "*.erofs", "runtime"]}}`, want: []string{"*.bundle", "*.bundle-*", "*.erofs", "runtime"}},
		{name: "escaped", yaml: `cluster: {runtime_bundle: {glob: ['runtime\?.bundle']}}`, want: []string{`runtime\?.bundle`}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := DecodeConductor(strings.NewReader(tt.yaml))
			if err != nil {
				t.Fatal(err)
			}
			if got := cfg.Cluster.RuntimeBundle.Glob; !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("glob = %#v, want %#v", got, tt.want)
			}
			if got := cfg.Clone().Cluster.RuntimeBundle.Patterns(); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("cloned patterns = %#v, want %#v", got, tt.want)
			}
			for name, codec := range map[string]struct {
				marshal   func(any) ([]byte, error)
				unmarshal func([]byte, any) error
			}{
				"json": {json.Marshal, json.Unmarshal},
				"yaml": {yaml.Marshal, yaml.Unmarshal},
			} {
				data, err := codec.marshal(cfg)
				if err != nil {
					t.Fatal(err)
				}
				var roundtrip Conductor
				if err := codec.unmarshal(data, &roundtrip); err != nil {
					t.Fatal(err)
				}
				if got := roundtrip.Cluster.RuntimeBundle.Glob; !reflect.DeepEqual(got, tt.want) {
					t.Fatalf("%s roundtrip glob = %#v, want %#v", name, got, tt.want)
				}
			}
		})
	}
}

func TestRuntimeBundleGlobProgrammaticDefaultsAndClone(t *testing.T) {
	var cfg Conductor
	if got := cfg.Cluster.RuntimeBundle.Patterns(); !reflect.DeepEqual(got, []string{"*.bundle"}) {
		t.Fatalf("zero config patterns = %#v", got)
	}
	if cfg.Clone().Cluster.RuntimeBundle.Glob != nil {
		t.Fatal("Clone changed nil glob")
	}
	cfg.Cluster.RuntimeBundle.Glob = []string{}
	if got := cfg.Clone().Cluster.RuntimeBundle.Glob; got == nil || len(got) != 0 {
		t.Fatalf("Clone lost explicit empty glob: %#v", got)
	}
	cfg.Cluster.RuntimeBundle.Glob = []string{"*.erofs"}
	clone := cfg.Clone()
	clone.Cluster.RuntimeBundle.Glob[0] = "*.bundle"
	patterns := cfg.Cluster.RuntimeBundle.Patterns()
	patterns[0] = "runtime"
	if cfg.Cluster.RuntimeBundle.Glob[0] != "*.erofs" {
		t.Fatal("Clone or Patterns shares the source slice")
	}
}

func TestRuntimeBundleGlobValidation(t *testing.T) {
	for _, pattern := range []string{"", "[", `runtime\`, "/opt/*.bundle", "subdir/*.bundle", "../*.bundle"} {
		t.Run(pattern, func(t *testing.T) {
			raw, err := yaml.Marshal(map[string]any{"cluster": map[string]any{"runtime_bundle": map[string]any{"glob": []string{pattern}}}})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := DecodeConductor(strings.NewReader(string(raw))); err == nil || !strings.Contains(err.Error(), "cluster.runtime_bundle.glob[0]") {
				t.Fatalf("decode error = %v", err)
			}
			cfg, err := DecodeConductor(strings.NewReader("api: {domain: example.test}\nsandbox: {boot: {kernel: /kernel, runtime: /runtime}}"))
			if err != nil {
				t.Fatal(err)
			}
			cfg.Cluster.RuntimeBundle.Glob = []string{pattern}
			if err := ValidateConductorFinal(cfg); err == nil || !strings.Contains(err.Error(), "cluster.runtime_bundle.glob[0]") {
				t.Fatalf("Configure/final validation error = %v", err)
			}
		})
	}
}
