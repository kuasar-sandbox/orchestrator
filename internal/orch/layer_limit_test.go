package orch

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"testing"

	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/layerlimit"
)

func TestLayerLimitExitClassification(t *testing.T) {
	for _, code := range []int{1, 78, 79, layerlimit.ExitCode, layerlimit.RejectedExitCode} {
		err := exec.Command("sh", "-c", "echo 'checkpoint layer limit exceeded' >&2; exit "+strconv.Itoa(code)).Run()
		wrapped := fmt.Errorf("child: %w", err)
		got := classifyLayerLimitExit(wrapped)
		if errors.Is(got, layerlimit.ErrExceeded) != (code == layerlimit.ExitCode || code == layerlimit.RejectedExitCode) {
			t.Fatalf("code=%d err=%v", code, got)
		}
		var child *exec.ExitError
		if !errors.As(got, &child) || child.ExitCode() != code {
			t.Fatal("lost child status")
		}
	}
}

func TestLayerLimitCaptureRejectionCleanup(t *testing.T) {
	for _, code := range []int{layerlimit.ExitCode, layerlimit.RejectedExitCode} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			f := pendingPauseFixture(t)
			stopRetirementWorkers(t, f.o)
			m := retiredTestOwnership(t, f)
			m.Role, m.MemoryID, m.MemoryEpoch = "", "", 0
			if err := f.o.saveRunOwnership(context.Background(), m); err != nil {
				t.Fatal(err)
			}
			child := exec.Command("sh", "-c", "exit "+strconv.Itoa(code)).Run()
			_, err := f.o.recoverCaptureOutcome(context.Background(), f.sb, &ctl.HostRetirementPermit{OperationID: m.RetirementOperationID}, types.ResumeSource{}, classifyLayerLimitExit(child))
			if !errors.Is(err, layerlimit.ErrExceeded) {
				t.Fatalf("lost limit: %v", err)
			}
			owner, found, getErr := f.o.st.RunPoolOwnership(context.Background(), m.RunID)
			if getErr != nil || !found {
				t.Fatalf("owner=%v %v", found, getErr)
			}
			if code == layerlimit.RejectedExitCode {
				if owner.RetirementOperationID != "" || errors.Is(err, errCaptureOutcomePending) {
					t.Fatalf("rejection retained intent: %+v %v", owner, err)
				}
			} else if owner.RetirementOperationID == "" || !errors.Is(err, errCaptureOutcomePending) {
				t.Fatalf("unproven outcome aborted: %+v %v", owner, err)
			}
		})
	}
}
