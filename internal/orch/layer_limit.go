package orch

import (
	"errors"
	"os/exec"

	"github.com/kuasar-sandbox/sandboxer/pkg/layerlimit"
)

// Only dedicated child exit statuses carry this contract; stderr is diagnostic.
func classifyLayerLimitExit(err error) error {
	var exit *exec.ExitError
	if errors.As(err, &exit) && (exit.ExitCode() == layerlimit.ExitCode || exit.ExitCode() == layerlimit.RejectedExitCode) {
		return errors.Join(layerlimit.ErrExceeded, err)
	}
	return err
}
