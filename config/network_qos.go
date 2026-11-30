package config

import (
	"fmt"

	"github.com/kuasar-sandbox/orchestrator/internal/strictjson"
	"gopkg.in/yaml.v3"
)

// ResourceNetwork configures virtio-net bandwidth and frame operations per
// second. Omitted leaves inherit; explicit zero clears an inherited limit.
type ResourceNetwork struct {
	Bandwidth *string `yaml:"bandwidth,omitempty" json:"bandwidth,omitempty"`
	PPS       *uint64 `yaml:"pps,omitempty" json:"pps,omitempty"`
}

func (c *ResourceNetwork) UnmarshalJSON(raw []byte) error {
	type wire ResourceNetwork
	var decoded wire
	if err := strictjson.Decode(raw, &decoded); err != nil {
		return fmt.Errorf("sandbox.resources.network: %w", err)
	}
	*c = ResourceNetwork(decoded)
	return nil
}

// Decode aliases and YAML merges before checking types; yaml.v3 otherwise
// accepts integral floats when assigning directly to uint64.
func (c *ResourceNetwork) UnmarshalYAML(node *yaml.Node) error {
	var fields map[string]yaml.Node
	if err := node.Decode(&fields); err != nil {
		return fmt.Errorf("sandbox.resources.network: %w", err)
	}
	for field, value := range fields {
		switch field {
		case "bandwidth":
			var decoded any
			if err := value.Decode(&decoded); err != nil {
				return fmt.Errorf("sandbox.resources.network.bandwidth: %w", err)
			}
			if decoded == nil {
				return fmt.Errorf("sandbox.resources.network.bandwidth must be a size")
			}
		case "pps":
			var decoded any
			if err := value.Decode(&decoded); err != nil {
				return fmt.Errorf("sandbox.resources.network.pps: %w", err)
			}
			switch decoded.(type) {
			case int, uint64:
			default:
				return fmt.Errorf("sandbox.resources.network.pps must be a nonnegative integer")
			}
			var count uint64
			if err := value.Decode(&count); err != nil {
				return fmt.Errorf("sandbox.resources.network.pps must be a nonnegative integer: %w", err)
			}
		default:
			return fmt.Errorf("sandbox.resources.network contains unknown field %q", field)
		}
	}
	type wire ResourceNetwork
	var decoded wire
	if err := node.Decode(&decoded); err != nil {
		return fmt.Errorf("sandbox.resources.network: %w", err)
	}
	*c = ResourceNetwork(decoded)
	return nil
}
