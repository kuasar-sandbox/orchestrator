package main

import (
	"encoding/json"
	"flag"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"testing"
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
