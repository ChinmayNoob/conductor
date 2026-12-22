package text

import (
	"testing"
	"unicode/utf8"
)

func TestClean(t *testing.T) {
	for in, want := range map[string]string{
		"plain":        "plain",
		"日本語":          "日本語",
		"caf\xe9":      "caf?",
		"a\x00b":       "a?b",
		"cut \xe6\x97": "cut ??",
	} {
		if got := Clean(in); got != want {
			t.Errorf("Clean(%q) = %q, want %q", in, got, want)
		}
		if len(want) != len(in) {
			t.Errorf("Clean(%q) changed the length", in)
		}
	}
}

func TestTruncateKeepsCharactersWhole(t *testing.T) {
	const s = "日本語"
	for limit := 0; limit <= len(s)+1; limit++ {
		got := Truncate(s, limit, "")
		if !utf8.ValidString(got) || len(got) > limit {
			t.Errorf("Truncate(%d) = %q", limit, got)
		}
	}
	if got := Truncate("abcdef", 3, "…"); got != "abc…" {
		t.Errorf("got %q", got)
	}
	if got := Truncate("abc", 3, "…"); got != "abc" {
		t.Errorf("got %q", got)
	}
}
