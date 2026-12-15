package types

import (
	"encoding/json"
	"errors"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"time"
)

// LiveTime keeps the millisecond admission boundary in storage and the
// locator. Public response timestamps are always RFC3339 UTC.
type LiveTime int64

func (t LiveTime) MarshalJSON() ([]byte, error) { return time.UnixMilli(int64(t)).UTC().MarshalJSON() }
func (t *LiveTime) UnmarshalJSON(raw []byte) error {
	var value time.Time
	if json.Unmarshal(raw, &value) != nil || value.UnixMilli() <= 0 || value.Nanosecond()%1000000 != 0 {
		return errors.New("invalid Live deadline")
	}
	*t = LiveTime(value.UnixMilli())
	return nil
}

type LiveResult struct {
	Result      string   `json:"result"`
	Address     string   `json:"liveAdvertisedAddr"`
	MaxSessions int      `json:"liveMaxSessions"`
	ExpiresAt   LiveTime `json:"liveExpiresAt,omitempty"`
}

type LiveExportResult struct {
	LiveResult
	artifact.LivePublishReport
}

type LiveWorkspaceResult struct {
	LiveResult
	artifact.LiveDiskReport
}
