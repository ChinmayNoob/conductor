// Package text makes strings safe to send and store. gRPC refuses strings
// that aren't valid UTF-8, and Postgres also refuses NUL characters.
package text

import (
	"strings"
	"unicode/utf8"
)

// Clean replaces NULs and every byte that isn't part of a valid character,
// which commands may well print, with '?'. The length stays the same, so byte
// offsets into the original (as used to follow live output) stay right.
func Clean(s string) string {
	if utf8.ValidString(s) && !strings.Contains(s, "\x00") {
		return s
	}
	b := []byte(s)
	for i := 0; i < len(b); {
		r, n := utf8.DecodeRune(b[i:])
		if r == 0 || (r == utf8.RuneError && n == 1) {
			b[i] = '?'
		}
		i += n
	}
	return string(b)
}

// CleanMap returns m with every key and value cleaned.
func CleanMap(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[Clean(k)] = Clean(v)
	}
	return out
}

// Truncate shortens s to at most limit bytes without splitting a character,
// adding suffix if anything was cut.
func Truncate(s string, limit int, suffix string) string {
	if len(s) <= limit {
		return s
	}
	for limit > 0 && !utf8.RuneStart(s[limit]) {
		limit--
	}
	return s[:limit] + suffix
}
