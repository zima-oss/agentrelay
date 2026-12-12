//go:build docker

// The wrapper script on the very images the Fargate tasks run (the pinned
// Alpine images, busybox's sh, timeout, base64 and fold), through `docker
// run` with Fargate's settings: read-only root, /tmp writable, user 65534.
// Run with `just test-docker`.
package ecs

import (
	"context"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zima-oss/agentrelay/internal/sandbox"
	"github.com/zima-oss/agentrelay/internal/sandbox/docker"
)

func runWrapped(t *testing.T, lang sandbox.Language, code, timeout string) sandbox.Result {
	t.Helper()
	args := []string{"run", "--rm", "--pull", "never", "--network", "none", "--read-only", "--tmpfs", "/tmp",
		"--user", "65534:65534", "-e", "AGENTRELAY_CODE=" + code, "-e", "AGENTRELAY_TIMEOUT=" + timeout,
		docker.Images[lang], "sh", "-c", wrapper, "sh"}
	out, err := exec.CommandContext(context.Background(), "docker", append(args, interpreters[lang]...)...).Output()
	if err != nil {
		t.Fatalf("docker run: %v", err)
	}
	seconds, _ := strconv.Atoi(timeout)
	res, complete, err := parse(strings.Split(strings.TrimRight(string(out), "\n"), "\n"), time.Duration(seconds)*time.Second)
	if err != nil || !complete {
		t.Fatalf("parse: complete %v, err %v, output %q", complete, err, out)
	}
	return res
}

func TestWrapperOnTheImages(t *testing.T) {
	programs := map[sandbox.Language]map[string]string{
		sandbox.Python: {"exit": "import sys\nprint('hello')\nsys.stderr.write('bad\\n')\nsys.exit(3)", "loop": "while True: pass",
			"flood": "import sys\nsys.stdout.write('x' * (1 << 20))", "clobber": "print('kept')\nopen('out', 'w').write('gone')"},
		sandbox.Node: {"exit": `console.log("hello"); process.stderr.write("bad\n"); process.exit(3)`, "loop": `for (;;) {}`,
			"flood": `process.stdout.write("x".repeat(1 << 20))`, "clobber": `console.log("kept"); require("fs").writeFileSync("out", "gone")`},
	}
	for _, lang := range sandbox.Languages {
		t.Run(string(lang), func(t *testing.T) {
			if res := runWrapped(t, lang, programs[lang]["exit"], "10"); res.Stdout != "hello\n" || res.Stderr != "bad\n" || res.ExitCode != 3 {
				t.Errorf("exit: %+v", res)
			}
			if res := runWrapped(t, lang, programs[lang]["loop"], "1"); !res.TimedOut || res.ExitCode != -1 {
				t.Errorf("loop: %+v", res)
			}
			if res := runWrapped(t, lang, programs[lang]["flood"], "10"); !res.Truncated || len(res.Stdout) != sandbox.MaxOutputBytes {
				t.Errorf("flood: truncated %v, %d bytes", res.Truncated, len(res.Stdout))
			}
			// Files named like the wrapper's captures do not touch the output.
			if res := runWrapped(t, lang, programs[lang]["clobber"], "10"); res.Stdout != "kept\n" {
				t.Errorf("clobber: %+v", res)
			}
		})
	}
}
