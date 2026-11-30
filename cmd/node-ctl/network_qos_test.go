package main

import (
	"reflect"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/orchestrator/config"
)

func TestRenderConductorConfigPreservesNetworkQoSZeroPresence(t *testing.T) {
	const input = `
api: { domain: config.test }
encryption_key: test-key
sandbox:
  boot: { kernel: /kernel, runtime: /runtime }
  resources:
    network: { bandwidth: 100MiB, pps: 0 }
`
	before, err := config.DecodeConductor(strings.NewReader(input))
	if err != nil {
		t.Fatal(err)
	}
	output, err := renderConductorConfig(false, false, writeConductorConfig(t, input))
	if err != nil {
		t.Fatal(err)
	}
	after, err := config.DecodeConductor(strings.NewReader(string(output)))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before.Sandbox.Resources.Network, after.Sandbox.Resources.Network) {
		t.Fatalf("normalized config changed network policy:\n%s", output)
	}
}
