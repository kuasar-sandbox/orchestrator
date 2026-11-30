package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestNetworkQoSPublicRoundtripClone(t *testing.T) {
	for _, input := range []string{
		"sandbox: {resources: {}}",
		"sandbox: {resources: {network: {}}}",
		"sandbox: {resources: {network: {bandwidth: 100MiB, pps: 0}}}",
		"sandbox: {resources: {network: {bandwidth: 0, pps: 18446744073709551615}}}",
		"sandbox: {resources: {network: {<<: {bandwidth: &rate 100MiB, pps: &count 0}, bandwidth: *rate, pps: *count}}}",
	} {
		t.Run(input, func(t *testing.T) {
			cfg, err := DecodeConductor(strings.NewReader(input))
			if err != nil {
				t.Fatal(err)
			}
			before := cfg.Sandbox.Resources.Network
			for _, marshal := range []func(any) ([]byte, error){yaml.Marshal, json.Marshal} {
				raw, err := marshal(cfg)
				if err != nil {
					t.Fatal(err)
				}
				after, err := DecodeConductor(strings.NewReader(string(raw)))
				if err != nil || !reflect.DeepEqual(before, after.Sandbox.Resources.Network) {
					t.Fatalf("network policy roundtrip: %v\n%s", err, raw)
				}
			}
			clone := cfg.Clone()
			if before != nil && before.PPS != nil {
				original := *before.PPS
				*clone.Sandbox.Resources.Network.PPS = 19
				if *before.PPS != original {
					t.Fatal("Conductor.Clone shared network PPS")
				}
			}
			if before != nil && before.Bandwidth != nil {
				original := *before.Bandwidth
				*clone.Sandbox.Resources.Network.Bandwidth = "1MiB"
				if *before.Bandwidth != original {
					t.Fatal("Conductor.Clone shared network bandwidth")
				}
			}
		})
	}
}

func TestNetworkQoSPublicStrictValues(t *testing.T) {
	for _, leaf := range []string{
		"pps: -1", "pps: 1.0", "pps: '1'", "pps: null", "pps: true",
		"pps: 18446744073709551616", "pps: &count 1.0",
		"bandwidth: ''", "bandwidth: null", "bandwidth: -1", "bandwidth: 10MiB/s",
		"bandwidth: 0.1B", "burst: 100",
	} {
		if _, err := DecodeConductor(strings.NewReader("sandbox: {resources: {network: {" + leaf + "}}}")); err == nil {
			t.Fatalf("invalid network policy accepted: %s", leaf)
		}
	}
	for _, raw := range []string{
		`{"pps":null}`, `{"pps":-1}`, `{"pps":1.0}`,
		`{"pps":"1"}`, `{"pps":18446744073709551616}`,
		`{"pps":0,"pps":1}`, `{"bandwidth":null}`, `{"burst":0}`,
	} {
		var value ResourceNetwork
		if err := json.Unmarshal([]byte(raw), &value); err == nil {
			t.Fatalf("invalid JSON policy accepted: %s", raw)
		}
	}
}

func TestNetworkQoSPublicOverlay(t *testing.T) {
	for _, overlay := range []string{"pps: 0", "pps: null"} {
		t.Run(overlay, func(t *testing.T) {
			dir := t.TempDir()
			base, over := filepath.Join(dir, "base.yaml"), filepath.Join(dir, "over.yaml")
			if err := os.WriteFile(base, []byte("sandbox: {resources: {network: {bandwidth: 100MiB, pps: 1000}}}"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(over, []byte("sandbox: {resources: {network: {"+overlay+"}}}"), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConductor(base + ":" + over)
			if err != nil {
				t.Fatal(err)
			}
			network := cfg.Sandbox.Resources.Network
			if network == nil || network.Bandwidth == nil || *network.Bandwidth != "100MiB" {
				t.Fatalf("overlay dropped inherited bandwidth: %+v", network)
			}
			if overlay == "pps: 0" && (network.PPS == nil || *network.PPS != 0) {
				t.Fatal("explicit zero became omitted")
			}
			if overlay == "pps: null" && network.PPS != nil {
				t.Fatal("existing YAML overlay deletion did not remove PPS")
			}
		})
	}
}
