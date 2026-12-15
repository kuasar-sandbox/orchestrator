package api

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/migrationtoken"
)

type LiveExportOptions struct {
	CheckpointID, Disk string
	ToTemplate         bool
	TTL                time.Duration
	MaxSessions        int
}

type livePublisher interface {
	PublishCheckpoint(context.Context, string, string, LiveExportOptions) (any, error)
	WithdrawCheckpoint(context.Context, string, string, string) error
}

func (a *API) exportLive(w http.ResponseWriter, r *http.Request, in WorkspaceExportOptions, name string, template bool) bool {
	if !in.Live {
		if in.TTL != nil || in.MaxSessions != nil {
			writeErr(w, 400, "ttl and maxSessions require Live publication")
			return true
		}
		return false
	}
	opts := LiveExportOptions{CheckpointID: in.CheckpointID, Disk: name, ToTemplate: template}
	if opts.CheckpointID == "" {
		writeErr(w, 400, "Live requires a retained checkpointID")
		return true
	}
	if in.TTL != nil {
		d, err := time.ParseDuration(*in.TTL)
		if err != nil || d < time.Millisecond || d%time.Millisecond != 0 {
			writeErr(w, 400, "ttl must be a positive whole number of milliseconds")
			return true
		}
		opts.TTL = d
	}
	if in.MaxSessions != nil {
		if *in.MaxSessions < 1 {
			writeErr(w, 400, "positive maxSessions required")
			return true
		}
		opts.MaxSessions = *in.MaxSessions
	}
	pub, ok := a.core.(livePublisher)
	if !ok {
		writeErr(w, 503, "Live publication unavailable")
		return true
	}
	result, err := pub.PublishCheckpoint(r.Context(), apiKeyFrom(r.Context()), r.PathValue("id"), opts)
	if errors.Is(err, migrationtoken.ErrTokenTooLarge) {
		writeErr(w, 413, "Live export exceeds the metadata limit")
		return true
	}
	if err != nil {
		a.fail(w, err)
		return true
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, 200, result)
	return true
}
func (a *API) withdrawLive(w http.ResponseWriter, r *http.Request) {
	pub, ok := a.core.(livePublisher)
	if !ok {
		writeErr(w, 503, "Live publication unavailable")
		return
	}
	if err := pub.WithdrawCheckpoint(r.Context(), apiKeyFrom(r.Context()), r.PathValue("id"), r.PathValue("checkpointID")); err != nil {
		a.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
