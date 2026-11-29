package api

import (
	"fmt"

	"github.com/kuasar-sandbox/orchestrator/internal/routesync"
)

// ValidateTimeout bounds explicit Connect and SetTimeout seconds before any
// target preparation or deadline mutation.
func ValidateTimeout(seconds int) error {
	if seconds < 0 {
		return fmt.Errorf("%w: timeout must be nonnegative", ErrBadRequest)
	}
	return ValidateCreateTimeout(seconds)
}

// ValidateCreateTimeout preserves Create's nonpositive-value defaulting while
// bounding every positive timeout to the shared node-link duration limit.
func ValidateCreateTimeout(seconds int) error {
	if int64(seconds) > routesync.MaxConnectTimeoutSeconds {
		return fmt.Errorf("%w: timeout must not exceed %d seconds", ErrBadRequest, routesync.MaxConnectTimeoutSeconds)
	}
	return nil
}
