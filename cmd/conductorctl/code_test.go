package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/client"
	"github.com/ChinmayNoob/conductor/test/stack"
)

// A run of code in the terminal: who has it, what it has done and got back,
// and what it was before.
func TestCodeInTheTerminal(t *testing.T) {
	c := terminal{t, stack.Start(t, nil)}
	file := filepath.Join(t.TempDir(), "shop.yaml")
	if err := os.WriteFile(file, []byte("{name: shop, code: {app: store, version: 3}}"), 0o600); err != nil {
		t.Fatal(err)
	}
	c.wants([]string{"workflow", "apply", "-f", file})
	c.wants([]string{"workflow", "defs"}, `shop .* code`)
	id := regexp.MustCompile(`ID: +(\S+)`).FindStringSubmatch(c.wants([]string{"workflow", "start", "shop"}))[1]
	c.wants([]string{"workflow", "get", id}, `Code: +version 3 of the app store, waits for a process that serves it \(turn 1\)\n`)

	p := &stack.CodeProcess{T: t, URL: c.s.URL, Key: c.s.Key, App: "store", Name: "one", Serves: map[string]int{"shop": 3}}
	turn := p.Turn()
	p.Start(turn, 0, "run", "reserve", map[string]any{"call": `reserve("A-7")`})
	p.Report(turn, "0", map[string]any{"status": "RUNNING", "error": "ValueError: busy", "failures": 1, "retry_in_seconds": 60})
	c.wants([]string{"workflow", "get", id}, `a process is at it \(turn 1\)\n`, `reserve +RUNNING, attempt 2 at \S+ +reserve\("A-7"\) +ValueError: busy\n`)
	p.Start(turn, 0, "run", "reserve", map[string]any{"attempt": 2})
	p.Report(turn, "0", map[string]any{"status": "COMPLETED", "result": map[string]any{"shelf": 3}, "failures": 1})
	p.Start(turn, 1, "sleep", "sleep", map[string]any{"call": "sleep(3 days)", "seconds": 259200})
	p.End(turn, map[string]any{"outcome": "waiting", "waiting": []int{1}})

	c.wants([]string{"workflow", "get", id}, `store, holds no process while it waits\n`,
		`reserve +COMPLETED, attempt 2 +reserve\("A-7"\) +\{"shelf": ?3\}\n`, `sleep +\S+ until \S+ \S+ +sleep\(3 days\) +-\n`)
	history := c.wants([]string{"workflow", "history", id}, `the run started\n`,
		`! reserve: attempt 1 failed and will be tried again: ValueError: busy\n`, `reserve: attempt 2 started`, `reserve completed`)
	started := regexp.MustCompile(`#(\d+) [^\n]*reserve: attempt 1 failed`).FindStringSubmatch(history)
	if started == nil {
		t.Fatalf("no number of the failure in\n%s", history)
	}
	if out := c.wants([]string{"workflow", "get", id, "-at", started[1]}, `reserve +RUNNING`); strings.Contains(out, "sleep(") {
		t.Errorf("the run already slept when reserve failed:\n%s", out)
	}
}

// Following a run prints a step when something came of it, and not all of
// them each time.
func TestNewsOfARunOfCode(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.Local)
	wf := &client.Workflow{Status: "RUNNING", Code: &client.CodeState{App: "store", Version: 1, Turn: 1, State: "running"},
		Steps: []client.WorkflowStep{{Name: "pack", Call: "pack(1)", Status: "RUNNING", Attempt: 1}}}
	var news codeNews
	check := func(want ...string) {
		t.Helper()
		if got := news.of(wf); strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Errorf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	}
	check("pack           RUNNING  pack(1)", "RUNNING: version 1 of the app store, a process is at it (turn 1)")
	check()
	wf.Steps[0].Status, wf.Steps[0].Result = "COMPLETED", []byte("7")
	wf.Steps = append(wf.Steps, client.WorkflowStep{Name: "sleep", Call: "sleep(1h)", Status: "RUNNING", Wait: &client.StepWait{Deadline: &at}})
	check("pack           COMPLETED  pack(1) -> 7", "sleep          RUNNING until 2026-01-02 03:04:05  sleep(1h)")
	wf.Code.State = "waiting"
	check("RUNNING: version 1 of the app store, holds no process while it waits")
	check()
}
