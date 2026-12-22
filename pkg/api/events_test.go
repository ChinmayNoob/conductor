package api

import "testing"

func TestWholeRunes(t *testing.T) {
	for in, want := range map[string]string{
		"":                  "",
		"abc":               "abc",
		"é":                 "é",
		"a\xc3":             "a",     // half of é
		"a\xe2\x82":         "a",     // two thirds of €
		"\xf0\x9f\x98":      "",      // most of an emoji
		"a\xf0\x9f\x9a\x82": "a🚂",    // all of one
		"a\xff":             "a\xff", // not text at all: passed on
		"\x82\x82\x82\x82":  "\x82\x82\x82\x82",
	} {
		if got := string(wholeRunes([]byte(in))); got != want {
			t.Errorf("wholeRunes(%q) = %q, want %q", in, got, want)
		}
	}
}
