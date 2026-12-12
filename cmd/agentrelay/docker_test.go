//go:build docker

// End to end against Docker: an MCP client asks the running server to
// run Python and Node code, and the code runs in a docker sandbox. Needs
// docker and the pinned images; run with `just test-docker`.

package main

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestRunCodeInDocker(t *testing.T) {
	base, stop := start(t, map[string]string{
		"AGENTRELAY_ADDR":      "127.0.0.1:0",
		"AGENTRELAY_DATA_FILE": filepath.Join(t.TempDir(), "events.jsonl"),
	})
	defer func() {
		if err := stop(); err != nil {
			t.Error(err)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	client := mcp.NewClient(&mcp.Implementation{Name: "e2e", Version: "v0"}, nil)
	cs, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: base + "/mcp"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cs.Close()

	for lang, code := range map[string]string{
		"python": "import socket\ntry:\n    socket.create_connection(('1.1.1.1', 53), timeout=2)\n    print('online')\nexcept OSError:\n    print('offline')",
		"node":   `require("net").connect(53, "1.1.1.1").on("connect", () => { console.log("online"); process.exit(0) }).on("error", () => console.log("offline"))`,
	} {
		res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "run_code", Arguments: map[string]any{"language": lang, "code": code}})
		if err != nil {
			t.Fatalf("%s: %v", lang, err)
		}
		var out struct {
			Status   string `json:"status"`
			Stdout   string `json:"stdout"`
			ExitCode int    `json:"exit_code"`
			Error    string `json:"error"`
		}
		raw, _ := json.Marshal(res.StructuredContent)
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatal(err)
		}
		if res.IsError || out.Status != "completed" || out.Stdout != "offline\n" || out.ExitCode != 0 {
			t.Errorf("%s: %s", lang, raw)
		}
	}
}
