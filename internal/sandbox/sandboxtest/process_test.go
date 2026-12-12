package sandboxtest

import (
	"testing"

	"github.com/zima-oss/agentrelay/internal/sandbox"
)

// TestProcessContract runs the contract on the plain process runner, for
// the languages this machine has (CI's Ubuntu image has both).
func TestProcessContract(t *testing.T) {
	var langs []sandbox.Language
	for _, l := range sandbox.Languages {
		if (Process{}).Available(l) {
			langs = append(langs, l)
		} else {
			t.Logf("%s is not installed: its cases are skipped", l)
		}
	}
	Contract(t, Process{}, Options{Languages: langs})
}
