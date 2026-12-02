package config

import (
	"fmt"
	"path"
	"slices"
	"strings"
)

// RuntimeBundleConfig controls which local runtime files are advertised when a
// node joins a cluster. It does not restrict runtimes used by Sandboxer.
type RuntimeBundleConfig struct {
	// Glob matches basenames in the lexical parent of sandbox.boot.runtime.
	// Patterns are ORed and use path.Match syntax; discovery is not recursive.
	// Omitted/null defaults to ["*.bundle"]. An explicit [] disables discovery.
	Glob []string `yaml:"glob" json:"glob"`
}

// Patterns returns the effective discovery patterns, including the default for
// zero-valued programmatic configuration. The returned slice is independent.
func (c RuntimeBundleConfig) Patterns() []string {
	if c.Glob == nil {
		return []string{"*.bundle"}
	}
	return slices.Clone(c.Glob)
}

func (c RuntimeBundleConfig) validate() error {
	for i, pattern := range c.Glob {
		field := fmt.Sprintf("cluster.runtime_bundle.glob[%d]", i)
		if pattern == "" || strings.Contains(pattern, "/") {
			return fmt.Errorf("config: %s must be a nonempty basename glob without '/'", field)
		}
		if _, err := path.Match(pattern, ""); err != nil {
			return fmt.Errorf("config: %s: %w", field, err)
		}
	}
	return nil
}
