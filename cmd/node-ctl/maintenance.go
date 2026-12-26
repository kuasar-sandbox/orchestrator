package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"

	"github.com/kuasar-sandbox/orchestrator/internal/configsock"
)

func maintenanceCmd(args []string, out io.Writer) error {
	usage := fmt.Errorf("usage: node-ctl maintenance status|drain|seal|resume [--socket PATH]")
	if len(args) == 0 {
		return usage
	}
	fs := flag.NewFlagSet("maintenance", flag.ContinueOnError)
	socket := fs.String("socket", "", "control socket (or NODE_CTL_SOCKET env)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return usage
	}
	method := http.MethodPut
	var req any
	switch args[0] {
	case "status":
		method = http.MethodGet
	case "drain":
		req = configsock.MaintenanceRequest{Phase: configsock.MaintenanceDraining}
	case "seal":
		req = configsock.MaintenanceRequest{Phase: configsock.MaintenanceSealed}
	case "resume":
		req = configsock.MaintenanceRequest{Phase: configsock.MaintenanceRunning}
	default:
		return usage
	}
	code, body, err := udsDo(resolveSocket(*socket), method, configsock.PathAdminMaintenance, nil, req)
	if err != nil {
		return err
	}
	if code != http.StatusOK && code != http.StatusConflict {
		return fmt.Errorf("maintenance: HTTP %d: %s", code, apiMessage(body))
	}
	var status configsock.MaintenanceStatus
	if err := json.Unmarshal(body, &status); err != nil {
		return err
	}
	if status.Phase == "" {
		return fmt.Errorf("maintenance: missing phase")
	}
	if err := json.NewEncoder(out).Encode(status); err != nil {
		return err
	}
	if code == http.StatusConflict {
		return configsock.ErrMaintenanceConflict
	}
	return nil
}
