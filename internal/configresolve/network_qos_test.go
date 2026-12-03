package configresolve

import (
	"reflect"
	"strings"
	"testing"

	publicconfig "github.com/kuasar-sandbox/orchestrator/config"
)

func TestNetworkQoSAdaptersPreservePresenceAndOwnership(t *testing.T) {
	for _, input := range []string{
		"sandbox: {resources: {}}",
		"sandbox: {resources: {network: {}}}",
		"sandbox: {resources: {network: {bandwidth: 100MiB, pps: 0}}}",
	} {
		cfg, err := publicconfig.DecodeConductor(strings.NewReader(input))
		if err != nil {
			t.Fatal(err)
		}
		before := cfg.Sandbox.Resources
		policy := SandboxResources(before)
		after := PublicSandboxResources(policy)
		materialized := MaterializedSandboxResources(before)
		if !reflect.DeepEqual(before.Network, after.Network) || !reflect.DeepEqual(before.Network, materialized.Network) {
			t.Fatalf("adapters changed network presence: %+v / %+v / %+v", before.Network, after.Network, materialized.Network)
		}
		if before.Network != nil && before.Network.PPS != nil {
			*policy.Network.PPS = 7
			*after.Network.Bandwidth = "0"
			if *before.Network.PPS != 0 || *before.Network.Bandwidth != "100MiB" ||
				*materialized.Network.PPS != 0 || *materialized.Network.Bandwidth != "100MiB" {
				t.Fatal("network policy adapters shared leaf pointers")
			}
		}
	}
}
