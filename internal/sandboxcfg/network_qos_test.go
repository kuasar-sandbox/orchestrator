package sandboxcfg

import (
	"reflect"
	"testing"

	"github.com/kuasar-sandbox/orchestrator/internal/types"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"gopkg.in/yaml.v3"
)

func TestNetworkQoSResourceMergeAndResolve(t *testing.T) {
	const nodeJSON = `{"network":{"bandwidth":"100MiB","pps":1000}}`
	base, err := ParseResourcePatch(nodeJSON)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, patch    string
		bandwidth, pps uint64
	}{
		{"inherit", `{}`, 100 << 20, 1000},
		{"empty mapping", `{"network":{}}`, 100 << 20, 1000},
		{"clear bandwidth", `{"network":{"bandwidth":"0"}}`, 0, 1000},
		{"clear pps", `{"network":{"pps":0}}`, 100 << 20, 0},
		{"clear both", `{"network":{"bandwidth":"0","pps":0}}`, 0, 0},
		{"replace defaults", `{"network":{"bandwidth":"200MiB","pps":2000}}`, 200 << 20, 2000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta, err := MergeMetadata(map[string]string{NsResource: nodeJSON}, map[string]string{NsResource: tc.patch})
			if err != nil {
				t.Fatal(err)
			}
			merged, err := ParseResourcePatch(meta[NsResource])
			if err != nil {
				t.Fatal(err)
			}
			patch, err := ParseResourcePatch(tc.patch)
			if err != nil {
				t.Fatal(err)
			}
			canonical, err := MarshalResourcePatch(patch)
			if err != nil {
				t.Fatal(err)
			}
			again, err := ParseResourcePatch(canonical)
			if err != nil || !reflect.DeepEqual(patch, again) {
				t.Fatalf("request presence changed: %s, %v", canonical, err)
			}
			for _, restore := range []bool{false, true} {
				resolved, err := ResolveResources(ResourceResolveInput{
					Node: NodeResourcePolicy{Network: base.Network}, Patch: patch,
					Restore: restore, ArtifactCapacity: &rtconfig.CapacityConfig{CPU: 2, Memory: "2GiB"},
				})
				if err != nil {
					t.Fatal(err)
				}
				limits, err := resolved.Network.Limits()
				if err != nil || limits.Bandwidth != tc.bandwidth || limits.PPS != tc.pps {
					t.Fatalf("restore=%v resolved=%+v error=%v", restore, limits, err)
				}
				if patch.Network != nil && patch.Network.PPS != nil && resolved.Network.PPS == nil {
					t.Fatal("explicit PPS zero was lost")
				}
				*resolved.Network.PPS = 71
			}
			*merged.Network.PPS = 19
			*merged.Network.Bandwidth = "1MiB"
			if *base.Network.PPS != 1000 || *base.Network.Bandwidth != "100MiB" {
				t.Fatal("merge or resolve mutated node policy")
			}
		})
	}
}

func TestNetworkQoSResourceStrictValuesAndOldDefaults(t *testing.T) {
	for _, raw := range []string{
		`{"network":null}`, `{"network":[]}`, `{"network":{"burst":0}}`,
		`{"network":{"pps":-1}}`, `{"network":{"pps":1.0}}`,
		`{"network":{"pps":null}}`, `{"network":{"pps":"1"}}`,
		`{"network":{"pps":18446744073709551616}}`, `{"network":{"pps":0,"pps":1}}`,
		`{"network":{"bandwidth":0}}`, `{"network":{"bandwidth":""}}`,
		`{"network":{"bandwidth":" "}}`, `{"network":{"bandwidth":null}}`,
		`{"network":{"bandwidth":"1MiB/s"}}`, `{"network":{"bandwidth":"0.1B"}}`,
	} {
		if _, err := ParseResourcePatch(raw); err == nil {
			t.Fatalf("invalid network request accepted: %s", raw)
		}
	}
	for _, raw := range []string{`{}`, `{"network":{}}`, `{"network":{"pps":18446744073709551615}}`} {
		patch, err := ParseResourcePatch(raw)
		if err != nil {
			t.Fatal(err)
		}
		resolved, err := ResolveResources(ResourceResolveInput{Patch: patch})
		if err != nil {
			t.Fatal(err)
		}
		limits, err := resolved.Network.Limits()
		if err != nil {
			t.Fatal(err)
		}
		wantPPS := uint64(0)
		if patch.Network != nil && patch.Network.PPS != nil {
			wantPPS = ^uint64(0)
		}
		if limits.Bandwidth != 0 || limits.PPS != wantPPS {
			t.Fatalf("old/default or integer boundary changed: %+v", limits)
		}
	}
}

func TestNetworkQoSHostYAMLImageFromAndRestore(t *testing.T) {
	for _, raw := range []string{
		`{}`, `{"network":{"bandwidth":"100MiB","pps":100000}}`,
		`{"network":{"bandwidth":"0","pps":0}}`,
	} {
		patch, err := ParseResourcePatch(raw)
		if err != nil {
			t.Fatal(err)
		}
		resources, err := ResolveResources(ResourceResolveInput{Patch: patch})
		if err != nil {
			t.Fatal(err)
		}
		for _, mode := range []types.LaunchMode{types.LaunchImage, types.LaunchCold, types.LaunchMemory} {
			p := artifactRendererParams(mode)
			if mode == types.LaunchImage {
				p = baseParams(types.ProfileBare)
			}
			p.Resources = resources
			body, err := p.BuildYAML()
			if err != nil {
				t.Fatal(err)
			}
			host, presence, err := loadMergedHostConfig(t, body)
			if err != nil {
				t.Fatal(err)
			}
			want := resources.Network.Clone()
			if !reflect.DeepEqual(host.Resources.Network, want) {
				t.Fatalf("Host YAML changed network policy for %s:\n%s", mode, body)
			}
			if mode == types.LaunchImage {
				continue
			}
			var runtime *rtconfig.SandboxConfig
			var portable *rtconfig.PortableSandboxConfig
			if mode == types.LaunchMemory {
				runtime, portable, err = rtconfig.ApplyRestoreRules(rendererPortableConfig(), host, presence)
			} else {
				runtime, portable, err = rtconfig.ApplyFromRules(rendererPortableConfig(), host, presence, rtconfig.ApplyFromOptions{})
			}
			if err != nil {
				t.Fatalf("mode=%s: %v\n%s", mode, err, body)
			}
			if !reflect.DeepEqual(runtime.Resources.Network, want) {
				t.Fatalf("runtime lost current host network policy for %s: %+v", mode, runtime.Resources.Network)
			}
			if runtime.Resources.Network.PPS != nil {
				*runtime.Resources.Network.PPS = 7
				if *host.Resources.Network.PPS == 7 {
					t.Fatal("runtime shared host PPS pointer")
				}
			}
			encoded, err := rtconfig.MarshalPortableSandboxConfig(portable)
			if err != nil {
				t.Fatal(err)
			}
			var document struct {
				Resources map[string]any `yaml:"resources"`
			}
			if err := yaml.Unmarshal(encoded, &document); err != nil {
				t.Fatal(err)
			}
			if _, leaked := document.Resources["network"]; leaked {
				t.Fatal("host network policy leaked into PortableSandboxConfig")
			}
		}
	}
}
