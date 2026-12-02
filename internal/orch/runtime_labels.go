package orch

import (
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/placement"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
)

// RuntimeLabels rebuilds reserved facts once at Node startup. The configured
// runtime's lexical parent is the inventory boundary, even if it is a symlink
// into a release directory. Validated globs match basenames with path.Match;
// an empty list advertises no runtimes. No watcher or download path is introduced.
func RuntimeLabels(configured map[string]string, primary string, globs []string, diagnose func(string, error)) map[string]string {
	labels := make(map[string]string, len(configured))
	for key, value := range configured {
		if !strings.HasPrefix(key, placement.RuntimeLabelPrefix) {
			labels[key] = value
		}
	}
	if len(globs) == 0 {
		return labels
	}
	primary = strings.TrimPrefix(primary, "file://")
	parent := filepath.Dir(primary)
	entries, err := os.ReadDir(parent)
	if err != nil {
		if diagnose != nil {
			diagnose(parent, err)
		}
		return labels
	}
	for _, entry := range entries {
		if entry.IsDir() || !matchesRuntimeGlob(globs, entry.Name()) {
			continue
		}
		candidate := filepath.Join(parent, entry.Name())
		// Follow symlinks while checking regularity before opening the candidate.
		// A broad glob must not block node registration on a FIFO or device.
		stat, err := os.Stat(candidate)
		if err != nil {
			if diagnose != nil {
				diagnose(candidate, err)
			}
			continue
		}
		if !stat.Mode().IsRegular() {
			continue
		}
		info, err := artifact.InspectRuntimeBundle(candidate)
		if err == nil {
			identity := manifest.RuntimeIdentity{Basename: entry.Name(), Digest: strings.TrimPrefix(info.Digest, "digest:")}
			err = identity.Validate()
		}
		if err != nil {
			if diagnose != nil {
				diagnose(candidate, err)
			}
			continue
		}
		labels[placement.RuntimeLabelPrefix+entry.Name()] = info.Digest
	}
	return labels
}

func matchesRuntimeGlob(globs []string, name string) bool {
	for _, pattern := range globs {
		if matched, _ := path.Match(pattern, name); matched {
			return true
		}
	}
	return false
}
