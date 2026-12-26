package configsock

import (
	"context"
	"errors"
	"net/http"
)

const (
	PathAdminMaintenance = "/internal/admin/maintenance"
	MaintenanceRunning   = "running"
	MaintenanceDraining  = "draining"
	MaintenanceSealed    = "sealed"
)

var ErrMaintenanceConflict = errors.New("maintenance transition blocked")

type MaintenanceRequest struct {
	Phase string `json:"phase"`
}

type MaintenanceStatus struct {
	Phase            string `json:"phase"`
	Drained          bool   `json:"drained"`
	Sandboxes        int    `json:"sandboxes"`
	Builds           int    `json:"builds"`
	QueuedBuilds     int    `json:"queuedBuilds"`
	RunningBuilds    int    `json:"runningBuilds"`
	OwnedRuns        int    `json:"ownedRuns"`
	LivePublications int    `json:"livePublications"`
	LiveSessions     int    `json:"liveSessions"`
	Inflight         int    `json:"inflight"`
}

type MaintenanceAdmin interface {
	Maintenance(context.Context, string) (MaintenanceStatus, error)
	BeginMaintenanceWrite() (func(), bool)
}

func (s *Server) handleMaintenance(w http.ResponseWriter, r *http.Request) {
	peer, ok := peerFrom(r.Context())
	if !ok || !s.adminAuthed(peer) {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "not authorized (admin)"})
		return
	}
	if s.deps.MaintenanceReady != nil {
		select {
		case <-s.deps.MaintenanceReady:
		default:
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "node recovery in progress"})
			return
		}
	}
	var req MaintenanceRequest
	if r.Method == http.MethodPut {
		if code := decodeTaskRequest(w, r, 1024, &req); code != 0 {
			writeJSON(w, code, map[string]string{"error": "invalid maintenance request"})
			return
		}
		switch req.Phase {
		case MaintenanceRunning, MaintenanceDraining, MaintenanceSealed:
		default:
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid maintenance phase"})
			return
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	v, err := s.deps.MaintenanceAdmin.Maintenance(r.Context(), req.Phase)
	if errors.Is(err, ErrMaintenanceConflict) {
		writeJSON(w, http.StatusConflict, v)
		return
	}
	if err != nil {
		s.log.Warn("maintenance operation failed", "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "maintenance unavailable"})
		return
	}
	writeJSON(w, http.StatusOK, v)
}

// GuardWrites covers both API listeners and local admin mutations. Keep the
// task, retirement and route channels open so accepted work can finish.
func GuardWrites(admin MaintenanceAdmin, next http.Handler) http.Handler {
	if admin == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			done, ok := admin.BeginMaintenanceWrite()
			if !ok {
				writeJSON(w, http.StatusServiceUnavailable, map[string]string{"message": "node sealed for maintenance", "code": "maintenance"})
				return
			}
			defer done()
		}
		next.ServeHTTP(w, r)
	})
}
