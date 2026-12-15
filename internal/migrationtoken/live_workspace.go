package migrationtoken

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"slices"
	"strings"

	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"github.com/kuasar-sandbox/orchestrator/internal/strictjson"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
)

type LiveWorkspace struct {
	Kind    string            `json:"kind"`
	Version int               `json:"v"`
	Disk    rtconfig.DiskV1   `json:"disk"`
	Source  livesource.Source `json:"liveSource"`
}

func (w LiveWorkspace) Inventory() (livesource.Source, error) {
	s, d := w.Source, w.Disk
	if w.Kind != "live-workspace" || w.Version != 1 || !livesource.ValidDiskName(s.DiskName) || s.Refs != nil || s.SandboxIndexes != nil || d.Validate() != nil || d.Size == nil || d.Base == "" || d.DiffTemplate != "" {
		return s, ErrInvalidPayload
	}
	for _, raw := range append([]string{d.Base}, d.BaseFromRefs...) {
		if strings.HasPrefix(raw, "live://") {
			s.Refs = append(s.Refs, raw)
		} else if r, err := types.ParsePortableRef(raw); err != nil || !r.Runtime.IsZero() || r.Scheme == "file" && r.Digest == "" {
			return s, ErrInvalidPayload
		}
	}
	slices.Sort(s.Refs)
	s.Refs = slices.Compact(s.Refs)
	if s.Validate() != nil {
		return s, ErrInvalidPayload
	}
	return s, nil
}

func SealLiveWorkspace(ctx context.Context, m KeyMaterial, w LiveWorkspace) (string, error) {
	if _, err := w.Inventory(); err != nil {
		return "", err
	}
	key, err := workspaceKeyContext(ctx, m)
	if err != nil {
		return "", err
	}
	defer clear(key)
	raw, err := json.Marshal(w)
	if err != nil {
		return "", ErrInvalidPayload
	}
	return sealEnvelope(rand.Reader, workspacePrefix, key, raw, []byte(workspacePrefix))
}

// OpenAnyWorkspace is used only where a Live owner can be supplied.
func OpenAnyWorkspace(ctx context.Context, m KeyMaterial, token string) (rtconfig.DiskV1, *livesource.Source, error) {
	var d rtconfig.DiskV1
	key, err := workspaceKeyContext(ctx, m)
	if err != nil {
		return d, nil, err
	}
	defer clear(key)
	raw, err := openEnvelope(token, workspacePrefix, key, []byte(workspacePrefix))
	if err != nil {
		return d, nil, err
	}
	var kind struct {
		Kind string `json:"kind"`
	}
	if json.Unmarshal(raw, &kind) != nil {
		return d, nil, ErrInvalidPayload
	}
	if kind.Kind != "live-workspace" {
		if json.Unmarshal(raw, &d) != nil || ValidateWorkspaceDisk(d) != nil {
			return rtconfig.DiskV1{}, nil, ErrInvalidPayload
		}
		return d, nil, nil
	}
	var w LiveWorkspace
	if strictjson.Decode(raw, &w) != nil {
		return d, nil, ErrInvalidPayload
	}
	source, err := w.Inventory()
	if err != nil {
		return d, nil, err
	}
	return w.Disk, &source, nil
}
