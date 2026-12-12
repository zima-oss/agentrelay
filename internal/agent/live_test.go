//go:build anthropic && docker

// The whole loop against the real Claude API and real Docker: run by hand
// with `just test-anthropic` (needs ANTHROPIC_API_KEY and the pinned
// sandbox images; costs a few cents).
package agent

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/zima-oss/agentrelay/internal/llm/anthropic"
	"github.com/zima-oss/agentrelay/internal/sandbox/docker"
)

func TestLiveSolve(t *testing.T) {
	key := os.Getenv("ANTHROPIC_API_KEY")
	if key == "" {
		t.Fatal("ANTHROPIC_API_KEY is not set")
	}
	model, err := anthropic.New(anthropic.Options{APIKey: key, Model: os.Getenv("AGENTRELAY_MODEL")})
	if err != nil {
		t.Fatal(err)
	}
	solver, err := New(Options{Model: model, Runner: docker.Runner{}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	res, err := solver.Solve(ctx, "What is the sum of the prime numbers below 10000? Compute it.")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("outcome %s after %d runs, %d turns, usage %+v: %s", res.Outcome, len(res.Runs), res.Turns, res.Usage, res.Answer)
	if res.Outcome != Answered || !strings.Contains(strings.ReplaceAll(res.Answer, ",", ""), "5736396") {
		t.Fatalf("result %+v", res)
	}
}
