// Package docker is the sandbox adapter that runs code in a throwaway
// container through the docker CLI. It works wherever `docker run` works:
// Docker Desktop on macOS and Windows, Docker Engine on Linux.
//
// Each run gets a fresh container with no network, a read-only root file
// system, a small writable /tmp, an unprivileged user, no capabilities, and
// caps on memory, CPU and process count. The container is removed after the
// run, also when the run times out.
package docker

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"github.com/zima-oss/agentrelay/internal/sandbox"
)

// Images are pinned by digest, one per language: a tag can be moved to
// other bytes, a digest cannot. Move a pin by hand (`docker buildx
// imagetools inspect python:3.14-alpine`) and run `just test-docker`.
var Images = map[sandbox.Language]string{
	sandbox.Python: "python:3.14-alpine@sha256:fc403c2c50f4565c87acd31ec1c134cd3bbd7819a35f3018307515d7ed1f6c86",
	sandbox.Node:   "node:24-alpine@sha256:0b019592717d952c939500c73f855a8441f7b6d0b9ad4b4cdcaf086c7de477c4",
}

// interpreters read the program from stdin ("-").
var interpreters = map[sandbox.Language][]string{
	sandbox.Python: {"python3", "-I", "-"},
	sandbox.Node:   {"node", "-"},
}

// exitDockerFailed is what `docker run` exits with when docker itself
// failed (no such image, daemon down) and the code never started.
const exitDockerFailed = 125

// removeTimeout bounds the `docker rm -f` of a stopped run.
const removeTimeout = 10 * time.Second

// Runner runs code in containers. The zero value is ready to use.
type Runner struct {
	// Docker is the docker CLI to call; default "docker" from PATH.
	Docker string
}

// Run implements sandbox.Runner.
func (r Runner) Run(ctx context.Context, req sandbox.Request) (sandbox.Result, error) {
	req, err := sandbox.Check(req)
	if err != nil {
		return sandbox.Result{}, err
	}
	docker, err := exec.LookPath(cmp.Or(r.Docker, "docker"))
	if err != nil {
		return sandbox.Result{}, fmt.Errorf("docker sandbox: %w", err)
	}
	name, err := containerName()
	if err != nil {
		return sandbox.Result{}, err
	}
	res, err := sandbox.Exec(ctx, req, sandbox.Command{
		Path: docker,
		Args: Args(name, req.Language),
		Stop: func() { remove(docker, name) },
	})
	if err != nil {
		return sandbox.Result{}, err
	}
	if res.ExitCode == exitDockerFailed {
		// The code never ran; this is the adapter failing, not the code.
		return sandbox.Result{}, fmt.Errorf("docker sandbox: docker run failed (pulled the images? `just sandbox-pull`): %s",
			strings.TrimSpace(res.Stderr))
	}
	return res, nil
}

// Args is the `docker run` command line for one run. It is exported so a
// test can check every isolation flag without a docker daemon.
func Args(name string, lang sandbox.Language) []string {
	args := []string{
		"run", "--rm", "--interactive", // stdin carries the code
		"--pull", "never", // a pull would eat the run's timeout; images come from `just sandbox-pull`
		"--name", name,
		"--network", "none",
		"--read-only",
		"--tmpfs", "/tmp:rw,nosuid,nodev,size=16m",
		"--workdir", "/tmp",
		"--env", "HOME=/tmp",
		"--user", "65534:65534", // nobody
		"--cap-drop", "ALL",
		"--security-opt", "no-new-privileges",
		"--pids-limit", "64",
		"--memory", "256m", "--memory-swap", "256m", // equal: no swap on top
		"--cpus", "1",
		Images[lang],
	}
	return append(args, interpreters[lang]...)
}

// remove force-removes the container of a run that must stop. Killing the
// docker client alone would leave the container running. It gets its own
// context: the run's context is already done when this is called.
func remove(docker, name string) {
	ctx, cancel := context.WithTimeout(context.Background(), removeTimeout)
	defer cancel()
	// The error is dropped on purpose: the container may have exited and
	// gone (--rm) between the timeout and this call.
	_ = exec.CommandContext(ctx, docker, "rm", "--force", name).Run() // #nosec G204 -- fixed args, name made by containerName
}

// containerName is unique per run, so a timed-out run can be found and removed.
func containerName() (string, error) {
	var random [8]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", fmt.Errorf("docker sandbox: container name: %w", err)
	}
	return "agentrelay-run-" + hex.EncodeToString(random[:]), nil
}
