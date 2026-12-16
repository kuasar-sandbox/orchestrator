package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/strictjson"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

// exportSandboxCmd implements `node-ctl export-sandbox <sid>` as a client of
// the running serve daemon's api plane (POST /sandboxes/{id}/export over the local
// control socket). --checkpoint selects a retained capture in any runtime state.
// With --to-template it publishes the selected sandbox capture as
// a portable ref and prints the reusable template id (usable via `e2b sandbox
// create`). Otherwise it prints a one-line opaque kmt1 migration token for
// `import-sandbox` on another node (the import reuses the source node-local id by
// default). Auth: E2B_API_KEY env (must own the sandbox).
func exportSandboxCmd(args []string, _ *slog.Logger) error {
	sid, rest := leadingPositional(args)
	fs := flag.NewFlagSet("export-sandbox", flag.ContinueOnError)
	socket := fs.String("socket", "", "orchestrator control socket (or NODE_CTL_SOCKET env)")
	var live liveFlags
	live.register(fs)
	checkpointID := fs.String("checkpoint", "", "export this retained checkpoint (ordinary consuming export removes it after success)")
	toTemplate := fs.Bool("to-template", false, "publish + print a reusable snapshot template id instead of a migration token")
	asJSON := fs.Bool("json", false, "print the complete export result and publication references")
	keepSource := fs.Bool("keep-source", false, "retain the paused source after successful export finalization (default: delete it)")
	requestTimeout := fs.Duration("timeout", 20*time.Minute, "maximum export request duration (positive Go duration, e.g. 20m)")
	if err := fs.Parse(rest); err != nil {
		return err
	}
	// flag stops at the first positional. A trailing --live or
	// --keep-source must never turn into a consuming export.
	if sid == "" && fs.NArg() == 1 {
		sid = fs.Arg(0)
	} else if fs.NArg() != 0 {
		return fmt.Errorf("export-sandbox accepts one sandbox ID before or after all options")
	}
	if sid == "" {
		return fmt.Errorf("usage: node-ctl export-sandbox <sid> [--checkpoint ID] [--live] [--ttl D] [--max-sessions N] [--to-template] [--keep-source] [--json] [--timeout D] [--socket S]")
	}
	if *requestTimeout <= 0 {
		return fmt.Errorf("export-sandbox: --timeout must be positive")
	}
	apiKey := os.Getenv("E2B_API_KEY")
	if apiKey == "" {
		return fmt.Errorf("export-sandbox: E2B_API_KEY is required")
	}
	body := map[string]any{"toTemplate": *toTemplate, "keepSource": *keepSource}
	if *checkpointID != "" {
		body["checkpointID"] = *checkpointID
	}
	opts := api.WorkspaceExportOptions{CheckpointID: *checkpointID}
	if err := live.apply(fs, &opts); err != nil {
		return err
	}
	if opts.Live {
		body["live"], body["keepSource"] = true, true
		if opts.TTL != nil {
			body["ttl"] = *opts.TTL
		}
		if opts.MaxSessions != nil {
			body["maxSessions"] = *opts.MaxSessions
		}
	}
	// Publishing a local Checkpoint materializes its fixed disk view and may
	// legitimately exceed the short administrative request timeout.
	code, resp, err := udsDoWithTimeout(resolveSocket(*socket), http.MethodPost,
		"/sandboxes/"+sid+"/export", map[string]string{"X-API-KEY": apiKey}, body, *requestTimeout)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("export-sandbox: %s", apiMessage(resp))
	}
	if opts.Live {
		return printLiveResult(resp, false, *toTemplate, *asJSON)
	}
	var out types.ExportResult
	if err := strictjson.Decode(resp, &out); err != nil {
		return fmt.Errorf("export-sandbox: %w", err)
	}
	if err := out.Validate(); err != nil {
		return fmt.Errorf("export-sandbox: %w", err)
	}
	if *asJSON {
		return json.NewEncoder(os.Stdout).Encode(out)
	}
	_, err = fmt.Fprintln(os.Stdout, out.Result)
	return err
}

// importSandboxCmd implements `node-ctl import-sandbox <token>` as a client of
// the daemon's api plane (POST /sandboxes/import): recreate a paused sandbox from a
// migration token on this node (which must share the remote store and have the tenant
// manifest-key added). Auth: E2B_API_KEY env.
func importSandboxCmd(args []string, _ *slog.Logger) error {
	tok, rest := leadingPositional(args)
	fs := flag.NewFlagSet("import-sandbox", flag.ContinueOnError)
	memory := fs.Bool("memory", true, "preserve memory state; false imports only E (default follows token)")
	socket := fs.String("socket", "", "orchestrator control socket (or NODE_CTL_SOCKET env)")
	if err := fs.Parse(rest); err != nil {
		return err
	}
	if tok == "" && fs.NArg() == 1 {
		tok = fs.Arg(0)
	} else if fs.NArg() != 0 {
		return fmt.Errorf("import-sandbox accepts one token before or after all options")
	}
	if tok == "" {
		return fmt.Errorf("usage: node-ctl import-sandbox <token> [--memory=true|false] [--socket S]")
	}
	apiKey := os.Getenv("E2B_API_KEY")
	if apiKey == "" {
		return fmt.Errorf("import-sandbox: E2B_API_KEY is required")
	}
	body := map[string]any{"token": tok}
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "memory" {
			body["memory"] = *memory
		}
	})
	code, resp, err := udsDo(resolveSocket(*socket), http.MethodPost,
		"/sandboxes/import", map[string]string{"X-API-KEY": apiKey}, body)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("import-sandbox: %s", apiMessage(resp))
	}
	var out struct {
		SandboxID string `json:"sandboxID"`
	}
	_ = json.Unmarshal(resp, &out)
	fmt.Fprintf(os.Stderr, "imported %s — resume on this node with: e2b sandbox resume %s\n", out.SandboxID, out.SandboxID)
	fmt.Println(out.SandboxID)
	return nil
}
