package sandboxcfg

import (
	"encoding/json"
	"fmt"
	"strings"

	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
)

// NetworkQoSPatch preserves per-leaf presence in node and request policy.
// It is independent of the network topology configured by NsNetwork.
type NetworkQoSPatch struct {
	Bandwidth *string `json:"bandwidth,omitempty" yaml:"bandwidth,omitempty"`
	PPS       *uint64 `json:"pps,omitempty" yaml:"pps,omitempty"`
}

func parseNetworkQoSPatch(path string, raw json.RawMessage) (*NetworkQoSPatch, error) {
	object, err := decodeJSONObject(path, raw)
	if err != nil {
		return nil, err
	}
	out := &NetworkQoSPatch{}
	for field, raw := range object {
		switch field {
		case "bandwidth":
			var value string
			if err := decodeLeaf(path+"."+field, raw, &value); err != nil {
				return nil, err
			}
			out.Bandwidth = &value
		case "pps":
			var value uint64
			if err := decodeLeaf(path+"."+field, raw, &value); err != nil {
				return nil, err
			}
			out.PPS = &value
		default:
			return nil, fmt.Errorf("%s contains unknown field %q", path, field)
		}
	}
	return out, nil
}

func resolveNetworkQoS(patch *NetworkQoSPatch, root string) (rtconfig.NetworkQoSConfig, error) {
	var cfg rtconfig.NetworkQoSConfig
	if patch != nil {
		if patch.Bandwidth != nil {
			if strings.TrimSpace(*patch.Bandwidth) == "" {
				return cfg, fmt.Errorf("%s.network.bandwidth must not be empty", root)
			}
			cfg.Bandwidth = *patch.Bandwidth
		}
		if patch.PPS != nil {
			value := *patch.PPS
			cfg.PPS = &value
		}
	}
	if err := cfg.Validate(); err != nil {
		return cfg, fmt.Errorf("%s.%s", root, strings.TrimPrefix(err.Error(), "resources."))
	}
	return cfg, nil
}

func mergeNetworkQoS(base, over *NetworkQoSPatch) *NetworkQoSPatch {
	if base == nil && over == nil {
		return nil
	}
	out := &NetworkQoSPatch{}
	for _, layer := range []*NetworkQoSPatch{base, over} {
		if layer == nil {
			continue
		}
		if layer.Bandwidth != nil {
			out.Bandwidth = stringPtr(*layer.Bandwidth)
		}
		if layer.PPS != nil {
			value := *layer.PPS
			out.PPS = &value
		}
	}
	return out
}
