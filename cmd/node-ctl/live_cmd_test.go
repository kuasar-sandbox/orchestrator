package main

import (
	"encoding/json"
	"flag"
	"net"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
)

func TestLiveCLIRequiresCompleteReport(t *testing.T) {
	root := manifest.NewLiveObjectRef([32]byte{1}).String()
	report, err := artifact.NewLivePublishReport(artifact.PublishReport{Refs: true, SandboxRef: root, SandboxRefs: []string{root}, RemovedRefs: []string{}}, []string{root}, artifact.RoleSandbox)
	if err != nil {
		t.Fatal(err)
	}
	result := types.LiveExportResult{LiveResult: types.LiveResult{Address: "node:1000", MaxSessions: 4, Result: "kmt1.example", ExpiresAt: 10000}, LivePublishReport: report}
	raw, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	if v, e := liveResult(raw, false, false); e != nil || v != result.Result {
		t.Fatal(v, e, string(raw))
	}
	if _, err = liveResult(raw, true, false); err == nil {
		t.Fatal("wrong disk view")
	}
	for _, omit := range []string{"live", "refs", "liveRefs", "sandboxRef", "result", "liveMaxSessions", "liveAdvertisedAddr"} {
		var fields map[string]any
		if err = json.Unmarshal(raw, &fields); err != nil {
			t.Fatal(err)
		}
		delete(fields, omit)
		b, _ := json.Marshal(fields)
		if _, err = liveResult(b, false, false); err == nil {
			t.Fatal("accepted without", omit)
		}
	}
}
func TestLiveCLIRejectsConflictingFlags(t *testing.T) {
	for _, args := range [][]string{{"--live", "--keep-source=false"}, {"--ttl=1m"}, {"--live", "--ttl=0s"}, {"--live", "--max-sessions=0"}} {
		var flags liveFlags
		fs := flag.NewFlagSet("export", flag.ContinueOnError)
		flags.register(fs)
		fs.Bool("keep-source", false, "")
		if err := fs.Parse(args); err != nil {
			t.Fatal(err)
		}
		if err := flags.apply(fs, &api.WorkspaceExportOptions{CheckpointID: "saved"}); err == nil {
			t.Fatal(args)
		}
	}
}

func TestLiveExportCLIArgumentOrder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.sock")
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("NODE_CTL_SOCKET", path)
	t.Setenv("E2B_API_KEY", "owner")
	calls := make(chan bool, 8)
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		err := json.NewDecoder(r.Body).Decode(&body)
		calls <- err == nil && r.Method == http.MethodPost && r.URL.Path == "/sandboxes/source/export" &&
			body["keepSource"] == true && body["live"] == true && body["checkpointID"] == "held" &&
			body["ttl"] == "30m" && body["maxSessions"] == float64(1)
		w.WriteHeader(http.StatusConflict)
	})}
	go server.Serve(listener)
	defer server.Close()
	flags := []string{"--socket", path, "--live", "--checkpoint", "held", "--ttl", "30m", "--max-sessions", "1"}
	for _, args := range [][]string{append([]string{"source"}, flags...), append(flags, "source")} {
		_ = exportSandboxCmd(args, nil)
		if len(calls) != 1 || !<-calls {
			t.Fatalf("incorrect request for %v", args)
		}
	}
	for _, args := range [][]string{
		{"--socket", path, "source", "--live", "--checkpoint", "held"},
		{"--checkpoint", "held", "source", "--live"},
		{"--checkpoint", "held", "--live", "source", "--ttl", "30m", "--max-sessions", "1"},
		{"source", "--checkpoint", ""},
		{"source", "another", "--keep-source"},
		{"--socket", path, "source", "--keep-source"},
	} {
		if err := exportSandboxCmd(args, nil); err == nil || len(calls) != 0 {
			t.Fatalf("unsafe export for %v", args)
		}
	}
	if err := importSandboxCmd([]string{"--socket", path, "token", "--memory=false"}, nil); err == nil || len(calls) != 0 {
		t.Fatal("ignored trailing memory option")
	}
}
