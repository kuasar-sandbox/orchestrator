package types

import "github.com/kuasar-sandbox/sandboxer/pkg/artifact"

type LiveResult struct {
	Result      string `json:"result"`
	Address     string `json:"liveAdvertisedAddr"`
	MaxSessions int    `json:"liveMaxSessions"`
	ExpiresAt   int64  `json:"liveExpiresAt,omitempty"`
}

type LiveExportResult struct {
	LiveResult
	artifact.LivePublishReport
}

type LiveWorkspaceResult struct {
	LiveResult
	artifact.LiveDiskReport
}
