package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"github.com/kuasar-sandbox/orchestrator/internal/migrationtoken"
	"github.com/kuasar-sandbox/orchestrator/internal/strictjson"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
)

type liveFlags struct {
	enabled bool
	ttl     string
	max     int
}

func (l *liveFlags) register(fs *flag.FlagSet) {
	fs.BoolVar(&l.enabled, "live", false, "serve a retained checkpoint on demand")
	fs.StringVar(&l.ttl, "ttl", "", "extend admission by this duration (for example 20m)")
	fs.IntVar(&l.max, "max-sessions", 0, "simultaneous readers of this checkpoint")
}
func (l liveFlags) apply(fs *flag.FlagSet, opt *api.WorkspaceExportOptions) error {
	seen := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { seen[f.Name] = true })
	if seen["checkpoint"] && opt.CheckpointID == "" {
		return errors.New("--checkpoint requires a non-empty ID")
	}
	if !l.enabled {
		if seen["ttl"] || seen["max-sessions"] {
			return errors.New("--ttl and --max-sessions require --live")
		}
		return nil
	}
	if opt.CheckpointID == "" {
		return errors.New("--live requires --checkpoint ID")
	}
	if seen["keep-source"] && fs.Lookup("keep-source").Value.String() != "true" {
		return errors.New("--live retains the source")
	}
	opt.Live = true
	if seen["ttl"] {
		d, err := time.ParseDuration(l.ttl)
		if err != nil || d < time.Millisecond || d%time.Millisecond != 0 {
			return errors.New("--ttl requires a positive whole number of milliseconds")
		}
		opt.TTL = &l.ttl
	}
	if seen["max-sessions"] {
		if l.max <= 0 {
			return errors.New("--max-sessions must be positive")
		}
		opt.MaxSessions = &l.max
	}
	return nil
}

// Never accept an ordinary response from an older source as a live export.
func liveResult(raw []byte, disk, template bool) (string, error) {
	bad := errors.New("invalid Live publication response")
	var fields map[string]json.RawMessage
	if strictjson.Decode(raw, &fields) != nil {
		return "", bad
	}
	var result types.LiveResult
	for key, dst := range map[string]any{"result": &result.Result, "liveAdvertisedAddr": &result.Address, "liveMaxSessions": &result.MaxSessions, "liveExpiresAt": &result.ExpiresAt} {
		if key == "liveExpiresAt" && fields[key] == nil {
			continue
		}
		if json.Unmarshal(fields[key], dst) != nil {
			return "", bad
		}
		delete(fields, key)
	}
	if _, _, err := livesource.Authority(result.Address); err != nil || result.MaxSessions < 1 || result.ExpiresAt < 0 {
		return "", bad
	}
	b, err := json.Marshal(fields)
	if err != nil {
		return "", bad
	}
	prefix := "kmt1."
	if disk {
		r, err := artifact.DecodeLiveDiskReport(b)
		if err != nil || !r.Live || !r.Refs || len(r.LiveRefs) == 0 {
			return "", bad
		}
		prefix = "kwt1."
	} else {
		role := artifact.RoleSandbox
		if fields["snapshotRef"] != nil {
			role = artifact.RoleSnapshot
		}
		r, err := artifact.DecodeLivePublishReport(b, role)
		if err != nil || !r.Live || !r.Refs || len(r.LiveRefs) == 0 {
			return "", bad
		}
		if template {
			t, e := types.ParseTemplateID(result.Result)
			if e != nil || !t.Live() || (t.Kind == types.KindSnp) != (role == artifact.RoleSnapshot) {
				return "", bad
			}
			route, rt, e := livesource.ParseLocator(t.Ref, t.Kind == types.KindSnp)
			if e != nil || route.Address != result.Address || route.ExpiresAt != int64(result.ExpiresAt) {
				return "", bad
			}
			if t.Kind == types.KindSnp {
				ref, e := livesource.Object(r.SnapshotRef)
				if e != nil || ref.Runtime != rt {
					return "", bad
				}
			}
			return result.Result, nil
		}
	}
	if len(result.Result) <= len(prefix) || len(result.Result) > migrationtoken.MaxWireSize || !strings.HasPrefix(result.Result, prefix) || strings.ContainsAny(result.Result, " \n\r\t") {
		return "", bad
	}
	return result.Result, nil
}
func printLiveResult(raw []byte, disk, template, asJSON bool) error {
	result, err := liveResult(raw, disk, template)
	if err != nil {
		return err
	}
	if asJSON {
		_, err = os.Stdout.Write(append(bytes.TrimSpace(raw), '\n'))
	} else {
		_, err = fmt.Fprintln(os.Stdout, result)
	}
	return err
}
func withdrawLiveCmd(args []string) error {
	sid, rest := leadingPositional(args)
	fs := flag.NewFlagSet("withdraw-live", flag.ContinueOnError)
	socket := fs.String("socket", "", "control socket (or NODE_CTL_SOCKET)")
	id := fs.String("checkpoint", "", "retained checkpoint ID")
	if err := fs.Parse(rest); err != nil {
		return err
	}
	if sid == "" && fs.NArg() == 1 {
		sid = fs.Arg(0)
	} else if fs.NArg() != 0 {
		return errors.New("withdraw-live accepts one sandbox ID")
	}
	if !types.ValidLocalSandboxID(sid) || *id == "" || strings.Contains(*id, "/") || *id == "." || *id == ".." {
		return errors.New("usage: node-ctl withdraw-live <sid> --checkpoint ID")
	}
	key := os.Getenv("E2B_API_KEY")
	if key == "" {
		return errors.New("E2B_API_KEY is required")
	}
	code, resp, err := udsDo(resolveSocket(*socket), http.MethodDelete, "/sandboxes/"+url.PathEscape(sid)+"/checkpoints/"+url.PathEscape(*id)+"/live", map[string]string{"X-API-KEY": key}, nil)
	if err != nil {
		return err
	}
	if code != http.StatusNoContent {
		return fmt.Errorf("withdraw-live (%d): %s", code, apiMessage(resp))
	}
	return nil
}
