package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
)

// Every way the service could print its configuration hides the key.
func TestSecretNeverPrints(t *testing.T) {
	const key = "sk-ant-api03-very-secret"
	cfg, err := Load(func(name string) string {
		if name == "ANTHROPIC_API_KEY" {
			return key
		}
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AnthropicKey.Reveal() != key {
		t.Fatal("Reveal must return the key")
	}

	var logged bytes.Buffer
	slog.New(slog.NewJSONHandler(&logged, nil)).Info("config", "cfg", cfg, "key", cfg.AnthropicKey)
	slog.New(slog.NewTextHandler(&logged, nil)).Info("config", "cfg", cfg, "key", cfg.AnthropicKey)
	encoded, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	outputs := map[string]string{
		"%v": fmt.Sprintf("%v", cfg), "%+v": fmt.Sprintf("%+v", cfg), "%#v": fmt.Sprintf("%#v", cfg),
		"%s": fmt.Sprintf("key=%s", cfg.AnthropicKey), "error": fmt.Errorf("bad key %v", cfg.AnthropicKey).Error(),
		"slog": logged.String(), "json": string(encoded),
	}
	// Verbs String does not serve; vet rejects them as constants, which is
	// how they slip into real code through a variable format.
	for _, verb := range []string{"%d", "%t", "%x", "%q", "%10.3f"} {
		outputs[verb] = fmt.Sprintf(verb, cfg)
	}
	for how, out := range outputs {
		if strings.Contains(out, key) {
			t.Errorf("%s shows the key: %s", how, out)
		}
		if !strings.Contains(out, redacted) {
			t.Errorf("%s does not say [REDACTED]: %s", how, out)
		}
	}
}
