package sandboxtest

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/zima-oss/agentrelay/internal/sandbox"
)

// Options tune the contract to what an adapter promises.
type Options struct {
	// Languages to run the code cases in; the adapter must support each.
	Languages []sandbox.Language
	// Isolated adds the cases only a real sandbox passes: no network,
	// read-only root file system, not root.
	Isolated bool
}

// snippets are the same programs in each language.
var snippets = map[sandbox.Language]map[string]string{
	sandbox.Python: {
		"hello":    `print("hello")`,
		"exit":     "import sys\nsys.stderr.write('bad\\n')\nsys.exit(3)",
		"loop":     "while True:\n    pass",
		"flood":    "import sys\nsys.stdout.write('x' * (1 << 20))",
		"network":  "import socket\nsocket.create_connection(('1.1.1.1', 53), timeout=3)\nprint('connected')",
		"write":    "open('/etc/agentrelay-probe', 'w').write('x')\nprint('wrote')",
		"tmp":      "open('/tmp/probe', 'w').write('ok')\nprint(open('/tmp/probe').read())",
		"identity": "import os\nprint(os.getuid())",
	},
	sandbox.Node: {
		"hello":    `console.log("hello")`,
		"exit":     `process.stderr.write("bad\n"); process.exit(3)`,
		"loop":     `for (;;) {}`,
		"flood":    `process.stdout.write("x".repeat(1 << 20))`,
		"network":  `require("net").connect(53, "1.1.1.1", () => { console.log("connected"); process.exit(0) }).on("error", e => { console.error(e.code); process.exit(1) }).setTimeout(3000, () => process.exit(2))`,
		"write":    `require("fs").writeFileSync("/etc/agentrelay-probe", "x"); console.log("wrote")`,
		"tmp":      `const fs = require("fs"); fs.writeFileSync("/tmp/probe", "ok"); console.log(fs.readFileSync("/tmp/probe", "utf8"))`,
		"identity": `console.log(process.getuid())`,
	},
}

// Contract checks that runner keeps the sandbox.Runner contract. Each
// adapter's tests call it; a new adapter passes it before it is wired in.
// No case depends on timing: the timeout case runs an endless loop.
func Contract(t *testing.T, runner sandbox.Runner, opts Options) {
	t.Helper()
	ctx := context.Background()

	t.Run("bad requests run nothing", func(t *testing.T) {
		for name, req := range map[string]sandbox.Request{
			"unknown language": {Language: "cobol", Code: "x"},
			"empty code":       {Language: sandbox.Python, Code: "  \n"},
			"too much code":    {Language: sandbox.Python, Code: strings.Repeat("#", sandbox.MaxCodeBytes+1)},
			"timeout too long": {Language: sandbox.Python, Code: "x", Timeout: sandbox.MaxTimeout + time.Second},
		} {
			if _, err := runner.Run(ctx, req); !errors.Is(err, sandbox.ErrBadRequest) {
				t.Errorf("%s: err = %v, want ErrBadRequest", name, err)
			}
		}
	})

	for _, lang := range opts.Languages {
		code := snippets[lang]
		run := func(t *testing.T, name string, timeout time.Duration) sandbox.Result {
			t.Helper()
			res, err := runner.Run(ctx, sandbox.Request{Language: lang, Code: code[name], Timeout: timeout})
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			return res
		}

		t.Run(string(lang), func(t *testing.T) {
			t.Run("prints and exits 0", func(t *testing.T) {
				res := run(t, "hello", 0)
				if res.Stdout != "hello\n" || res.ExitCode != 0 || res.TimedOut || res.Truncated {
					t.Errorf("got %+v", res)
				}
			})
			t.Run("exit code and stderr are a result", func(t *testing.T) {
				res := run(t, "exit", 0)
				if res.ExitCode != 3 || res.Stderr != "bad\n" {
					t.Errorf("got %+v", res)
				}
			})
			t.Run("endless loop times out", func(t *testing.T) {
				res := run(t, "loop", 2*time.Second)
				if !res.TimedOut || res.ExitCode != -1 {
					t.Errorf("got %+v", res)
				}
			})
			t.Run("output is capped", func(t *testing.T) {
				res := run(t, "flood", 0)
				if !res.Truncated || len(res.Stdout) != sandbox.MaxOutputBytes {
					t.Errorf("truncated=%v len=%d", res.Truncated, len(res.Stdout))
				}
			})
			t.Run("a cancelled caller gets an error, not a result", func(t *testing.T) {
				cancelled, cancel := context.WithCancel(ctx)
				cancel()
				_, err := runner.Run(cancelled, sandbox.Request{Language: lang, Code: code["loop"]})
				if !errors.Is(err, context.Canceled) {
					t.Errorf("err = %v, want context.Canceled", err)
				}
			})
			if !opts.Isolated {
				return
			}
			t.Run("no network", func(t *testing.T) {
				res := run(t, "network", 0)
				if res.ExitCode == 0 || strings.Contains(res.Stdout, "connected") {
					t.Errorf("connected out: %+v", res)
				}
			})
			t.Run("root file system is read-only", func(t *testing.T) {
				res := run(t, "write", 0)
				if res.ExitCode == 0 || strings.Contains(res.Stdout, "wrote") {
					t.Errorf("wrote to /etc: %+v", res)
				}
			})
			t.Run("/tmp is writable", func(t *testing.T) {
				if res := run(t, "tmp", 0); res.Stdout != "ok\n" {
					t.Errorf("got %+v", res)
				}
			})
			t.Run("not root", func(t *testing.T) {
				if res := run(t, "identity", 0); res.Stdout == "0\n" || res.ExitCode != 0 {
					t.Errorf("got %+v", res)
				}
			})
		})
	}
}
