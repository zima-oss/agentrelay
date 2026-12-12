//go:build docker

// The contract against a real docker daemon. It needs the pinned images
// (`just sandbox-pull`) and runs by hand with `just test-docker`, not in
// the gate: CI would pull ~70 MB of images on every run.

package docker

import (
	"testing"

	"github.com/zima-oss/agentrelay/internal/sandbox"
	"github.com/zima-oss/agentrelay/internal/sandbox/sandboxtest"
)

func TestDockerContract(t *testing.T) {
	sandboxtest.Contract(t, Runner{}, sandboxtest.Options{Languages: sandbox.Languages, Isolated: true})
}
