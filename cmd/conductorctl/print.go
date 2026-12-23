package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"
)

// What tasks print, and much else that the API returns, was written by
// programs and models. On a terminal it could move the cursor, rewrite lines
// above, set the title or the clipboard. So everything this command prints
// goes through a plainWriter.

var stdout io.Writer = &plainWriter{w: os.Stdout}

func printf(format string, args ...any) { fmt.Fprintf(stdout, format, args...) }
func println(args ...any)               { fmt.Fprintln(stdout, args...) }
func print(args ...any)                 { fmt.Fprint(stdout, args...) }

// rawUnlessTerminal is for a task's own bytes, which a file or another program
// should get as they are.
func rawUnlessTerminal() io.Writer {
	if fi, err := os.Stdout.Stat(); err == nil && fi.Mode()&os.ModeCharDevice == 0 {
		return os.Stdout
	}
	return stdout
}

// plainWriter passes on text, line ends and tabs. Colors are dropped, and any
// other character that wouldn't be seen for what it is becomes an escape like
// \u001b. That is JSON's notation, so JSON keeps its meaning.
type plainWriter struct {
	w    io.Writer
	rest []byte // the beginning of a character or color that isn't whole yet
}

func (p *plainWriter) Write(b []byte) (int, error) {
	in := append(p.rest, b...)
	p.rest = nil
	out := make([]byte, 0, len(in))
	for len(in) > 0 {
		if in[0] == '\x1b' {
			n, whole := colorLen(in)
			if !whole {
				p.rest = bytes.Clone(in)
				break
			}
			if n > 0 {
				in = in[n:]
				continue
			}
		}
		if !utf8.FullRune(in) {
			p.rest = bytes.Clone(in)
			break
		}
		r, n := utf8.DecodeRune(in)
		switch {
		case r == '\r' && len(in) > 1 && in[1] == '\n':
		case r == '\n' || r == '\t' || !hidden(r):
			out = utf8.AppendRune(out, r)
		case r > 0xffff:
			hi, lo := utf16.EncodeRune(r)
			out = fmt.Appendf(out, `\u%04x\u%04x`, hi, lo)
		default:
			out = fmt.Appendf(out, `\u%04x`, r)
		}
		in = in[n:]
	}
	if _, err := p.w.Write(out); err != nil {
		return 0, err
	}
	return len(b), nil
}

// hidden reports whether a terminal acts on a character instead of showing
// it: control characters, and those that turn the direction of the text
// around or can't be seen. (A joiner is part of many emoji.)
func hidden(r rune) bool {
	return unicode.IsControl(r) || unicode.Is(unicode.Cf, r) && r != '\u200d' || r == '\u2028' || r == '\u2029'
}

// colorLen returns the length of the color sequence that b begins with, 0 if
// it is something else. Whole is false if more input could make it one.
func colorLen(b []byte) (n int, whole bool) {
	const most = 40
	if len(b) == 1 {
		return 0, false
	}
	if b[1] != '[' {
		return 0, true
	}
	for i, c := range b[2:min(len(b), most)] {
		switch {
		case c == 'm':
			return i + 3, true
		case c != ';' && c != ':' && (c < '0' || c > '9'):
			return 0, true
		}
	}
	return 0, len(b) >= most
}
