package config

import (
	"fmt"
	"io"
	"log/slog"
)

// redacted is what a Secret prints as, in every format.
const redacted = "[REDACTED]"

// Secret holds a credential. Every way Go prints or encodes a value
// (fmt's %v %+v %#v %s, slog, JSON, text) shows "[REDACTED]", so logging a
// Config, or an error that quotes one, never leaks the key. Reveal is the
// one way to read it, and it is called once, where the key is handed to
// the client that sends it.
type Secret struct {
	value string
}

// NewSecret wraps a value.
func NewSecret(value string) Secret { return Secret{value: value} }

// Reveal returns the value. Call it only to hand the key to its client.
func (s Secret) Reveal() string { return s.value }

// IsSet reports whether there is a value.
func (s Secret) IsSet() bool { return s.value != "" }

// String covers %v and %s.
func (s Secret) String() string { return redacted }

// GoString covers %#v, which would otherwise print the struct's fields.
func (s Secret) GoString() string { return redacted }

// LogValue covers slog, in any handler.
func (s Secret) LogValue() slog.Value { return slog.StringValue(redacted) }

// Format covers every other fmt verb (%d, %t, %x...). Without it, fmt
// reflects into the struct for verbs String does not serve and prints the
// field.
func (s Secret) Format(state fmt.State, _ rune) { _, _ = io.WriteString(state, redacted) }

// MarshalText covers encoding/json and anything else that uses it.
func (s Secret) MarshalText() ([]byte, error) { return []byte(redacted), nil }
