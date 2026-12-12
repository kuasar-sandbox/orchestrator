package main

import (
	"context"
	"github.com/kuasar-sandbox/orchestrator/internal/checkpointcapture"
	"io"
	"os"
	"os/signal"
	"syscall"
)

func checkpointCaptureCmd(in io.Reader, out io.Writer) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return checkpointcapture.Serve(ctx, in, out)
}
