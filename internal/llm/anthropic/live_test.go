//go:build anthropic

// Against the real Claude API: run by hand with `just test-anthropic`
// (needs ANTHROPIC_API_KEY; each run costs a few cents).
package anthropic

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/zima-oss/agentrelay/internal/llm"
)

func TestLiveComplete(t *testing.T) {
	key := os.Getenv("ANTHROPIC_API_KEY")
	if key == "" {
		t.Fatal("ANTHROPIC_API_KEY is not set")
	}
	model, err := New(Options{APIKey: key, Model: os.Getenv("AGENTRELAY_MODEL"), Effort: "low"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	resp, err := model.Complete(ctx, llm.Request{
		MaxTokens: 2000,
		Messages:  []llm.Message{{Role: llm.User, Blocks: []llm.Block{{Kind: llm.Text, Text: "Reply with the single word: ok"}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("stop %s, usage %+v, text %q", resp.Stop, resp.Usage, resp.Text())
	if resp.Stop != llm.EndTurn || resp.Text() == "" || resp.Usage.OutputTokens == 0 {
		t.Fatalf("unexpected answer %+v", resp)
	}
}
