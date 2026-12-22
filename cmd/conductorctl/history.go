package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/client"
)

// workflowHistory prints what happened to a run, a line per change.
func (a *cli) workflowHistory(ctx context.Context, args []string) error {
	pos, rest, err := positional(args, 1, "workflow history <id> [-step S]")
	if err != nil {
		return err
	}
	fs := flag.NewFlagSet("workflow history", flag.ExitOnError)
	step := fs.String("step", "", "only what happened to this step")
	_ = fs.Parse(rest)

	h, err := a.c.WorkflowHistory(ctx, pos[0])
	if err != nil {
		return err
	}
	if *step != "" {
		h.Entries = only(h.Entries, *step)
	}
	if a.output == "json" {
		return printJSON(h)
	}
	switch h.Recording {
	case "none":
		fmt.Println("This run has no history: it had finished before Conductor began to record it.")
		return nil
	case "partial":
		fmt.Println("This run was already going when Conductor began to record history.")
	}
	return printTimeline(h.Entries)
}

func only(entries []client.HistoryEntry, step string) []client.HistoryEntry {
	kept := []client.HistoryEntry{}
	for _, e := range entries {
		if e.Step == step {
			kept = append(kept, e)
		}
	}
	return kept
}

// printTimeline shows when each change was as the time since the first one.
// What went wrong has a mark, to be found at a glance.
func printTimeline(entries []client.HistoryEntry) error {
	if len(entries) == 0 {
		return nil
	}
	start := entries[0].At
	now := start
	fmt.Printf("Started %s\n\n", start.Local().Format(time.DateTime))
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	for _, e := range entries {
		// A time is when the change's transaction began, so of two at once the
		// later change can have the earlier one. Going back would only confuse.
		if e.At.After(now) {
			now = e.At
		}
		mark := " "
		if wentWrong(e.Event) {
			mark = "!"
		}
		// Right-aligned, so only what ends with a tab is a column.
		fmt.Fprintf(tw, "#%d\t%s\t %s %s\n", e.Seq, sinceStart(now.Sub(start)), mark, e.Text)
	}
	return tw.Flush()
}

func wentWrong(event string) bool {
	return strings.HasSuffix(event, "failed") || strings.HasSuffix(event, ".retrying")
}

// sinceStart is a time after the start, like +0.042s or +1h02m03s.
func sinceStart(d time.Duration) string {
	if d < time.Minute {
		return fmt.Sprintf("+%.3fs", d.Seconds())
	}
	return "+" + d.Round(time.Second).String()
}

// moment is the value of a flag that names an entry of a run's history: 12,
// or #12 as the timeline has it.
type moment struct{ seq int64 }

func (m *moment) String() string { return "" }

func (m *moment) Set(s string) error {
	seq, err := strconv.ParseInt(strings.TrimPrefix(s, "#"), 10, 64)
	if err != nil || seq < 1 {
		return errors.New("it must be the number of an entry, from: conductorctl workflow history <id>")
	}
	m.seq = seq
	return nil
}

func momentFlag(fs *flag.FlagSet) *moment {
	m := &moment{}
	fs.Var(m, "at", "as of this `entry` of the run's history")
	return m
}

// workflowGet shows a run as it is, or as it was.
func (a *cli) workflowGet(ctx context.Context, args []string) error {
	pos, rest, err := positional(args, 1, "workflow get <id> [-at N]")
	if err != nil {
		return err
	}
	fs := flag.NewFlagSet("workflow get", flag.ExitOnError)
	at := momentFlag(fs)
	_ = fs.Parse(rest)
	if at.seq == 0 {
		return a.printWorkflow(a.c.GetWorkflow(ctx, pos[0]))
	}
	wf, err := a.c.GetWorkflowAt(ctx, pos[0], at.seq)
	if err != nil {
		return err
	}
	return a.printPast(wf)
}

// printPast shows a run at a moment of its history, with how far the
// attempts of each step had got.
func (a *cli) printPast(wf *client.Workflow) error {
	if a.output == "json" {
		return printJSON(wf)
	}
	fmt.Printf("As of:    #%d, %s\n", wf.AsOf.Seq, wf.AsOf.At.Local().Format(time.DateTime+".000"))
	printRun(wf)
	if wf.Code != nil {
		return printCode(wf)
	}
	fmt.Println()
	tw := table("STEP", "STATUS", "ATTEMPT", "TOOK", "RESULT")
	for _, s := range wf.Steps {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", s.Name, stepStatus(&s), attempts(&s), tookUntil(&s, wf.AsOf.At),
			truncate(cmp.Or(s.Error, formatMap(s.Outputs), "-"), 60))
	}
	return tw.Flush()
}

// attempts is the last attempt of a step's task and where it was.
func attempts(s *client.WorkflowStep) string {
	if len(s.Attempts) == 0 {
		return "-"
	}
	last := s.Attempts[len(s.Attempts)-1]
	return fmt.Sprintf("%d %s", last.Attempt, strings.ToLower(last.Status))
}

func tookUntil(s *client.WorkflowStep, now time.Time) string {
	if s.StartedAt == nil {
		return "-"
	}
	end := now
	if s.EndedAt != nil {
		end = *s.EndedAt
	}
	return end.Sub(*s.StartedAt).Round(time.Millisecond).String()
}

// stepStatus is a step's progress, and whose work it is if not this run's.
func stepStatus(s *client.WorkflowStep) string {
	if s.InheritedFrom != "" {
		return s.Progress() + " by " + shortID(s.InheritedFrom)
	}
	return s.Progress()
}

func shortID(id string) string { return id[:min(8, len(id))] }

// printLineage says which run this one is from, and which are from it.
func printLineage(wf *client.Workflow) {
	if o := wf.ForkedFrom; o != nil {
		gone := ""
		if o.Deleted {
			gone = " (deleted)"
		}
		fmt.Printf("Fork of:  %s%s, from step %s\n", o.ID, gone, o.Step)
	}
	for _, f := range wf.Forks {
		fmt.Printf("Fork:     %s, from step %s, %s\n", f.ID, f.Step, f.Status)
	}
}

// workflowFork starts a new run from a step of a finished one.
func (a *cli) workflowFork(ctx context.Context, args []string) error {
	const use = "workflow fork <id> -from STEP [-version N] [-input JSON] [-key K] [-wait]"
	pos, rest, err := positional(args, 1, use)
	if err != nil {
		return err
	}
	fs := flag.NewFlagSet("workflow fork", flag.ExitOnError)
	from := fs.String("from", "", "the step to run anew, with everything after it")
	version := fs.Int("version", 0, "definition version (default the original run's)")
	input := fs.String("input", "", "inputs to change, as a JSON object")
	key := fs.String("key", "", "idempotency key")
	wait := fs.Bool("wait", false, "follow the new run until it finishes")
	_ = fs.Parse(rest)
	if *from == "" {
		return errors.New("usage: " + use)
	}
	in, err := parseJSONFlag(*input)
	if err != nil {
		return err
	}
	wf, err := a.c.ForkWorkflow(ctx, pos[0], client.ForkRequest{FromStep: *from, Version: *version, Input: in, IdempotencyKey: *key})
	if err != nil {
		return err
	}
	if *wait {
		return a.workflowWatch(ctx, wf.ID, false)
	}
	return a.printWorkflow(wf, nil)
}
