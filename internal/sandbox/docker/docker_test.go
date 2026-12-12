package docker

import (
	"slices"
	"strings"
	"testing"

	"github.com/zima-oss/agentrelay/internal/sandbox"
)

// TestArgsIsolate checks the isolation flags without a docker daemon; the
// contract test (build tag docker) checks that they work.
func TestArgsIsolate(t *testing.T) {
	for _, lang := range sandbox.Languages {
		args := strings.Join(Args("agentrelay-run-x", lang), " ")
		for _, want := range []string{
			"--network none", "--read-only", "--user 65534:65534", "--cap-drop ALL",
			"--security-opt no-new-privileges", "--pids-limit 64", "--memory 256m --memory-swap 256m",
			"--pull never", "--rm", "--name agentrelay-run-x",
		} {
			if !strings.Contains(args, want) {
				t.Errorf("%s: args lack %q: %s", lang, want, args)
			}
		}
		if !strings.Contains(args, "@sha256:") {
			t.Errorf("%s: image is not pinned by digest: %s", lang, args)
		}
		if !strings.HasSuffix(args, " -") {
			t.Errorf("%s: the interpreter must read the code from stdin: %s", lang, args)
		}
	}
}

func TestEveryLanguageHasAnImage(t *testing.T) {
	for _, lang := range sandbox.Languages {
		if Images[lang] == "" || interpreters[lang] == nil {
			t.Errorf("%s has no image or interpreter", lang)
		}
	}
	if len(Images) != len(sandbox.Languages) || slices.Contains(sandbox.Languages, "") {
		t.Errorf("images %v do not match languages %v", Images, sandbox.Languages)
	}
}

func TestContainerNamesDiffer(t *testing.T) {
	a, errA := containerName()
	b, errB := containerName()
	if errA != nil || errB != nil || a == b {
		t.Errorf("names %q, %q (%v, %v)", a, b, errA, errB)
	}
}
