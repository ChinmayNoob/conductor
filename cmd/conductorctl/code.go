package main

import (
	"cmp"
	"fmt"
	"strings"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/client"
)

// Runs of workflows that are code. They have no graph to show: their steps
// are in the order in which the function came to them, and what each did and
// got back says more than its name.

func printCode(wf *client.Workflow) error {
	fmt.Printf("Code:     %s\n", codeState(wf))
	if len(wf.Code.Result) > 0 {
		fmt.Printf("Result:   %s\n", truncate(string(wf.Code.Result), 200))
	}
	if len(wf.Steps) == 0 {
		return nil
	}
	fmt.Println()
	tw := table("STEP", "STATUS", "CALL", "RESULT")
	for _, s := range wf.Steps {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", s.Name, codeStatus(&s), truncate(cmp.Or(s.Call, "-"), 50), truncate(outcome(&s), 60))
	}
	return tw.Flush()
}

// codeState says who has the run, which matters most when nobody does.
func codeState(wf *client.Workflow) string {
	c := wf.Code
	which := fmt.Sprintf("version %d of the app %s", c.Version, c.App)
	switch c.State {
	case "running":
		return fmt.Sprintf("%s, a process is at it (turn %d)", which, c.Turn)
	case "queued":
		return fmt.Sprintf("%s, waits for a process that serves it (turn %d)", which, c.Turn)
	case "waiting":
		return which + ", holds no process while it waits"
	}
	return which
}

// codeStatus is a step's status with what makes it take long.
func codeStatus(s *client.WorkflowStep) string {
	status := stepStatus(s)
	switch {
	case s.Status == "RUNNING" && s.RetryAt != nil:
		return fmt.Sprintf("%s, attempt %d at %s", status, s.Attempt+1, s.RetryAt.Local().Format(time.TimeOnly))
	case s.Status == "RUNNING" && s.Wait != nil && s.Wait.Deadline != nil:
		return status + " until " + s.Wait.Deadline.Local().Format(time.DateTime)
	case s.Attempt > 1:
		return fmt.Sprintf("%s, attempt %d", status, s.Attempt)
	}
	return status
}

func outcome(s *client.WorkflowStep) string {
	large := ""
	if len(s.Result) == 0 && s.ResultBytes > 0 {
		large = fmt.Sprintf("(%d bytes)", s.ResultBytes)
	}
	return cmp.Or(s.Error, string(s.Result), large, "-")
}

// codeNews tells what changed in a run since it was last asked. A function
// can do thousands of steps, so listing all of them each time won't do.
type codeNews struct {
	run   string
	steps map[string]string
}

func (n *codeNews) of(wf *client.Workflow) []string {
	if n.steps == nil {
		n.steps = map[string]string{}
	}
	var lines []string
	for _, s := range wf.Steps {
		status := codeStatus(&s)
		if n.steps[s.Name] == status {
			continue
		}
		n.steps[s.Name] = status
		line := fmt.Sprintf("%-14s %s  %s", s.Name, status, truncate(s.Call, 60))
		if got := outcome(&s); got != "-" {
			line += " -> " + truncate(got, 60)
		}
		lines = append(lines, strings.TrimSpace(line))
	}
	if now := wf.Status + ": " + codeState(wf); now != n.run {
		n.run = now
		lines = append(lines, now)
	}
	return lines
}
