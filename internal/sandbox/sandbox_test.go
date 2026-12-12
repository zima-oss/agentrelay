package sandbox

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestCheck(t *testing.T) {
	got, err := Check(Request{Language: Python, Code: "print(1)"})
	if err != nil || got.Timeout != DefaultTimeout {
		t.Fatalf("got %+v, %v", got, err)
	}
	for _, bad := range []Request{
		{Language: "ruby", Code: "x"},
		{Language: Node, Code: ""},
		{Language: Node, Code: strings.Repeat("x", MaxCodeBytes+1)},
		{Language: Node, Code: "x", Timeout: -time.Second},
		{Language: Node, Code: "x", Timeout: MaxTimeout + 1},
	} {
		if _, err := Check(bad); !errors.Is(err, ErrBadRequest) {
			t.Errorf("Check(%q, %d bytes, %s) = %v, want ErrBadRequest", bad.Language, len(bad.Code), bad.Timeout, err)
		}
	}
}

func TestCappedKeepsTheFirstBytes(t *testing.T) {
	c := &capped{limit: 5}
	for _, part := range []string{"abc", "def", "gh"} {
		if n, err := c.Write([]byte(part)); n != len(part) || err != nil {
			t.Fatalf("Write(%q) = %d, %v; a capped writer must accept everything", part, n, err)
		}
	}
	if c.String() != "abcde" || !c.cut {
		t.Errorf("got %q cut=%v", c.String(), c.cut)
	}
}
