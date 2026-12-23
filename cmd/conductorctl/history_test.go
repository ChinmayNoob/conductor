package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/ChinmayNoob/conductor/pkg/client"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/test/stack"
)

// asCLI makes the test binary behave as conductorctl, so that the tests run
// the real program with real arguments.
const asCLI = "CONDUCTORCTL_TEST_MAIN"

func TestMain(m *testing.M) {
	if os.Getenv(asCLI) != "" {
		main()
		return
	}
	os.Exit(m.Run())
}

type terminal struct {
	t *testing.T
	s *stack.Stack
}

// run returns what conductorctl prints, on both streams, and whether it
// succeeded.
func (c terminal) run(args ...string) (string, bool) {
	c.t.Helper()
	cmd := exec.Command(os.Args[0], args...)
	cmd.Env = append(os.Environ(), asCLI+"=1", "CONDUCTOR_URL="+c.s.URL, "CONDUCTOR_API_KEY="+c.s.Key, "CONDUCTOR_NAMESPACE=")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		c.t.Fatal(err)
	}
	return string(out), err == nil
}

// wants runs conductorctl and checks that it succeeds and prints lines that
// match, in this order.
func (c terminal) wants(args []string, lines ...string) string {
	c.t.Helper()
	out, ok := c.run(args...)
	if !ok || !regexp.MustCompile("(?s)"+strings.Join(lines, ".*")).MatchString(out) {
		c.t.Errorf("%s printed\n%s\nwant %q", strings.Join(args, " "), out, lines)
	}
	return out
}

const release = `
name: release
inputs: {to: {default: staging}}
defaults: {retries: 1, retry_delay: 1}
steps:
  - {name: build, run: build}
  - {name: deploy, run: fail, depends_on: [build], env: {TO: "${{ inputs.to }}"}}
`

func TestTimeTravelInTheTerminal(t *testing.T) {
	c := terminal{t, stack.Start(t, func(_ context.Context, task *grpcapi.TaskRequest) (string, map[string]string, error) {
		if task.Data == "fail" {
			return "", nil, errors.New("exit status 1")
		}
		return "", map[string]string{"did": task.Data}, nil
	})}
	apply := func(definition string) {
		t.Helper()
		file := filepath.Join(t.TempDir(), "release.yaml")
		if err := os.WriteFile(file, []byte(definition), 0o600); err != nil {
			t.Fatal(err)
		}
		c.wants([]string{"workflow", "apply", "-f", file})
	}
	apply(release)
	out, ok := c.run("workflow", "start", "release", "-wait")
	if ok {
		t.Errorf("a failed run is a success:\n%s", out)
	}
	id := regexp.MustCompile(`ID: +(\S+)`).FindStringSubmatch(out)[1]

	// These tasks end at once, so the report of an end may overtake that of
	// the start, which then goes unrecorded.
	c.wants([]string{"workflow", "history", id},
		`Started `, `#\d+  \+0\.000s +the run started\n`, `build: attempt 1 (started on worker 7|completed)\n`, `  build completed\n`,
		`! deploy: attempt 1 failed and will be retried: exit status 1\n`, `! deploy: attempt 2 failed: exit status 1\n`, `! the run failed`)
	if out = c.wants([]string{"workflow", "history", id, "-step", "build"}, `build completed`); strings.Contains(out, "deploy") {
		t.Errorf("build's history has deploy in it:\n%s", out)
	}

	out, _ = c.run("-o", "json", "workflow", "history", id)
	var h client.History
	if err := json.Unmarshal([]byte(out), &h); err != nil || h.Recording != "full" || len(h.Entries) != h.Total {
		t.Fatalf("as JSON: %v\n%s", err, out)
	}
	retry := ""
	for _, e := range h.Entries {
		if e.Event == "task.retrying" {
			retry = strconv.FormatInt(e.Seq, 10)
		}
	}
	for _, at := range []string{retry, "#" + retry} {
		c.wants([]string{"workflow", "get", id, "-at", at},
			`As of: +#`+retry+`, `, `Status: +RUNNING\n`, `build +COMPLETED +1 completed +\S+s +did=build\n`, `deploy +RUNNING +1 failed +\S+s`)
	}
	c.wants([]string{"workflow", "get", id}, `Status: +FAILED\n`, `deploy +FAILED`)

	apply(strings.Replace(release, "run: fail", "run: deploy", 1))
	out = c.wants([]string{"workflow", "fork", id, "-from", "deploy", "-version", "2", "-input", `{"to": "prod"}`, "-wait"},
		`Status: +COMPLETED\n`, `"prod"`, `Fork of: +`+id+`, from step deploy\n`, `build +COMPLETED by `+id[:8], `did=deploy`)
	second := regexp.MustCompile(`ID: +(\S+)`).FindStringSubmatch(out)[1]
	c.wants([]string{"workflow", "get", id}, `Fork: +`+second+`, from step deploy, COMPLETED\n`)

	for _, bad := range [][]string{
		{"workflow", "fork", id},
		{"workflow", "fork", id, "-from", "nope"},
		{"workflow", "get", id, "-at", "x"},
		{"workflow", "get", id, "-at", "999999"},
		{"workflow", "history"},
	} {
		if out, ok := c.run(bad...); ok || strings.TrimSpace(out) == "" {
			t.Errorf("%v succeeded, or doesn't say why not: %s", bad, out)
		}
	}
}
