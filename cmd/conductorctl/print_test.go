package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func plain(chunks ...string) string {
	var out bytes.Buffer
	w := &plainWriter{w: &out}
	for _, c := range chunks {
		_, _ = w.Write([]byte(c))
	}
	return out.String()
}

func TestHostileTextCantDriveTheTerminal(t *testing.T) {
	for name, c := range map[string]struct{ in, want string }{
		"plain":            {"héllo\tthere 👩‍💻\n", "héllo\tthere 👩‍💻\n"},
		"Windows lines":    {"a\r\nb\r\n", "a\nb\n"},
		"colors":           {"\x1b[31mred\x1b[0m \x1b[1;38:5:9mbold\x1b[m", "red bold"},
		"clear the screen": {"\x1b[2J\x1b[H$ whoami", `\u001b[2J\u001b[H$ whoami`},
		"window title":     {"\x1b]0;root@prod\x07", `\u001b]0;root@prod\u0007`},
		"clipboard":        {"\x1b]52;c;cHduZWQ=\x1b\\", `\u001b]52;c;cHduZWQ=\u001b\`},
		"rewrite the line": {"FAILED\rCOMPLETED", `FAILED\u000dCOMPLETED`},
		"backspaces":       {"no\b\bok", `no\u0008\u0008ok`},
		"8-bit control":    {"\u009b2J", `\u009b2J`},
		"text direction":   {"if admin\u202e:nimda", `if admin\u202e:nimda`},
		"unseen":           {"a\u200bb\U000e0041", `a\u200bb\udb40\udc41`},
		"broken UTF-8":     {"a\xffb", "a\ufffdb"},
	} {
		if got := plain(c.in); got != c.want {
			t.Errorf("%s: got %q, want %q", name, got, c.want)
		}
		// Live output is cut anywhere.
		var chunks []string
		for i := range len(c.in) {
			chunks = append(chunks, c.in[i:i+1])
		}
		if name == "Windows lines" {
			continue // a lone \r can't know what follows
		}
		if got := plain(chunks...); got != c.want {
			t.Errorf("%s, byte by byte: got %q, want %q", name, got, c.want)
		}
	}
}

func TestPrintedJSONKeepsItsMeaning(t *testing.T) {
	want := "\x1b[31m\u009b\x7f\u202e\U000e0041é"
	raw, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	var got string
	if err := json.Unmarshal([]byte(plain(string(raw))), &got); err != nil || got != want {
		t.Errorf("got %q (%v), want %q", got, err, want)
	}
}

// Where a program's files are saved, they can't replace or leave anything.
func TestSaveFile(t *testing.T) {
	outside := t.TempDir()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := saveFile(root, "out/chart.csv", []byte("1,2")); err != nil {
		t.Fatal(err)
	}
	if err := saveFile(root, "out/chart.csv", []byte("3,4")); err == nil {
		t.Error("a file was replaced")
	}
	if err := saveFile(root, "../escaped", nil); err == nil {
		t.Error("a file was written outside")
	}
	if err := os.Symlink(outside, filepath.Join(dir, "link")); err == nil { // Windows may not allow it
		if err := saveFile(root, "link/escaped", nil); err == nil {
			t.Error("a file was written through a link")
		}
	}
	if raw, _ := os.ReadFile(filepath.Join(dir, "out", "chart.csv")); string(raw) != "1,2" {
		t.Errorf("the file is %q", raw)
	}
}
