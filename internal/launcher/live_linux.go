package launcher

import (
	"context"
	"encoding/hex"
	"errors"
	"os"
	"strconv"
	"strings"

	"github.com/coreos/go-systemd/v22/dbus"
)

type LiveProcess struct {
	Invocation, Boot string
	PID              int
	StartTicks       int64
}

func liveTicks(pid int) (int64, error) {
	stat, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return 0, err
	}
	i := strings.LastIndexByte(string(stat), ')')
	fields := strings.Fields(string(stat[i+1:]))
	if i < 0 || len(fields) < 20 {
		return 0, errors.New("invalid publisher process identity")
	}
	return strconv.ParseInt(fields[19], 10, 64)
}

func (s *Systemd) VerifyLiveProcess(ctx context.Context, unit string, pid int, invocation string) (LiveProcess, error) {
	var p LiveProcess
	var props, specific map[string]any
	err := s.read(ctx, func(conn systemdConn) error {
		var err error
		props, err = conn.GetUnitPropertiesContext(ctx, unit)
		if err != nil {
			return err
		}
		specific, err = conn.GetUnitTypePropertiesContext(ctx, unit, "Service")
		return err
	})
	if err != nil {
		return p, err
	}
	id, _ := props["InvocationID"].([]byte)
	main, _ := specific["MainPID"].(uint32)
	group, _ := specific["ControlGroup"].(string)
	if group == "" {
		group, _ = props["ControlGroup"].(string)
	}
	if pid <= 0 || pid != int(main) || len(id) != 16 || hex.EncodeToString(id) != invocation || group == "" || props["ActiveState"] != "active" {
		return p, errors.New("unexpected Live publisher unit identity")
	}
	cgroup, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/cgroup")
	if err != nil || !strings.Contains("\n"+string(cgroup), "\n0::"+group+"\n") {
		return p, errors.New("unexpected Live publisher cgroup")
	}
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return p, err
	}
	ticks, err := liveTicks(pid)
	return LiveProcess{Invocation: invocation, Boot: strings.TrimSpace(string(boot)), PID: pid, StartTicks: ticks}, err
}

// A pending start and a process in the old incarnation both prevent
// retirement, even if the service has disappeared from ListUnits.
func (s *Systemd) LiveGone(ctx context.Context, unit string, p LiveProcess) (bool, error) {
	var jobs []dbus.JobStatus
	err := s.read(ctx, func(conn systemdConn) error {
		var err error
		jobs, err = conn.ListJobsContext(ctx)
		return err
	})
	if err != nil {
		return false, err
	}
	for _, j := range jobs {
		if j.Unit == unit {
			return false, nil
		}
	}
	units, err := s.List(ctx, unit)
	if err != nil {
		return false, err
	}
	for _, u := range units {
		if u.Name == unit && u.ActiveState != "failed" {
			return false, nil
		}
	}
	if p.PID == 0 {
		return true, nil
	}
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return false, err
	}
	if strings.TrimSpace(string(boot)) != p.Boot {
		return true, nil
	}
	ticks, err := liveTicks(p.PID)
	if os.IsNotExist(err) {
		return true, nil
	}
	return err == nil && ticks != p.StartTicks, err
}
