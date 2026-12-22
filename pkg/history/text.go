package history

import (
	"fmt"
	"strings"

	"github.com/google/uuid"
)

// maxReason is how much of an error a line of text has room for.
const maxReason = 200

// Text says in one line what happened, for timelines.
func (e *Entry) Text() string {
	subject, what, _ := strings.Cut(e.Event, ".")
	switch subject {
	case "run":
		return e.runText(what)
	case "step", "item":
		return e.stepText(what)
	case "task":
		return e.taskText(what)
	case "agent":
		return e.agentText(what)
	case "signal":
		return fmt.Sprintf("signal %q arrived", e.Detail.Signal) + by(e.Detail.By)
	}
	return e.Event
}

func (e *Entry) runText(what string) string {
	switch what {
	case "started":
		if e.Detail.From != nil {
			return fmt.Sprintf("the run started, forked from run %s at step %s", short(*e.Detail.From), e.Detail.FromStep)
		}
		return "the run started"
	case "recorded":
		return "recording began; the run was already " + strings.ToLower(e.Status)
	case "cancel_requested":
		return "someone asked to cancel the run"
	case "compensating":
		return "the run stops and undoes its work" + e.reason()
	case "cancelled":
		return "the run was cancelled"
	}
	return "the run " + what + e.reason()
}

func (e *Entry) stepText(what string) string {
	name := e.name()
	switch what {
	case "started":
		if e.Attempt > 1 {
			return fmt.Sprintf("%s: attempt %d started", name, e.Attempt)
		}
		return name + " started"
	case "retrying":
		return fmt.Sprintf("%s: attempt %d failed and will be tried again", name, e.Attempt) + e.reason()
	case "waiting":
		if e.Detail.Wait == "sleep" {
			if e.Detail.Deadline == nil {
				return name + " sleeps"
			}
			return name + " sleeps until " + e.Detail.Deadline.UTC().Format("2 Jan 2006 15:04:05 UTC")
		}
		if e.Detail.Wait == "signal" {
			return fmt.Sprintf("%s waits for the signal %q", name, e.Detail.Message)
		}
		return name + " waits for approval" + colon(e.Detail.Message)
	case "decided":
		return name + " " + e.decision()
	case "inherited":
		if e.Detail.From == nil {
			return name + " kept its result"
		}
		return fmt.Sprintf("%s kept its result from run %s", name, short(*e.Detail.From))
	case "fanned_out":
		return fmt.Sprintf("%s has %s", name, count(e.Detail.Items, "item"))
	case "recorded":
		return name + " was " + strings.ReplaceAll(strings.ToLower(e.Status), "_", " ")
	case "cancelled":
		return name + " was cancelled"
	case "skipped":
		return name + " was skipped"
	case "compensating":
		return name + " is being undone"
	case "compensated":
		if e.Detail.NothingToUndo {
			return name + " has nothing to undo"
		}
		return name + " was undone"
	case "compensation_failed":
		return name + " could not be undone" + e.reason()
	}
	return name + " " + what + e.reason()
}

func (e *Entry) decision() string {
	signal := e.Detail.Wait == "signal"
	switch {
	case e.Detail.Decision == "CANCELLED":
		return "stopped waiting"
	case e.Detail.Wait == "sleep":
		return "woke up"
	case e.Detail.Decision == "FAILED" && signal:
		return "gave up waiting" + e.reason()
	case e.Detail.Decision == "FAILED":
		return "was not approved" + e.reason()
	case signal:
		return "got its signal" + by(e.Detail.By)
	}
	return "was approved" + by(e.Detail.By)
}

func (e *Entry) taskText(what string) string {
	if e.Detail.Role == "turn" {
		return e.turnText(what)
	}
	name := e.name()
	if e.Undo {
		name = "undoing " + name
	}
	switch e.Detail.Role {
	case "llm":
		name = fmt.Sprintf("%s, model call %d", name, e.Detail.Turn)
	case "tool":
		name += ", tool call"
	case "list":
		name += ", listing the tools of " + e.Detail.Call
	}
	attempt := fmt.Sprintf("attempt %d", e.Attempt)
	switch what {
	case "queued":
		return name + ": queued"
	case "picked":
		return name + ": " + attempt + " picked"
	case "started":
		return fmt.Sprintf("%s: %s started on worker %d", name, attempt, e.WorkerID)
	case "retrying":
		return name + ": " + attempt + " failed and will be retried" + e.reason()
	case "requeued":
		return name + ": " + attempt + " went back to the queue, no worker took it"
	case "cancel_requested":
		return name + ": asked to stop"
	case "recorded":
		return name + ": was " + strings.ToLower(e.Status)
	case "cancelled":
		return name + ": cancelled"
	}
	return name + ": " + attempt + " " + what + e.reason()
}

// turnText is about a turn of code: a process has the run, from where the
// function was to where it has to wait.
func (e *Entry) turnText(what string) string {
	name := fmt.Sprintf("turn %d: ", e.Detail.Turn)
	switch what {
	case "queued":
		return name + "waits for a process"
	case "picked":
		return name + "handed out"
	case "started":
		return fmt.Sprintf("%sprocess %d goes on with the function", name, e.WorkerID)
	case "completed":
		return name + "over"
	case "failed":
		return name + "its process was lost" + colon(strings.TrimPrefix(e.Error, "task lost: "))
	case "requeued":
		return name + "handed back"
	case "cancelled":
		return name + "not needed any more"
	}
	return name + what
}

func (e *Entry) agentText(what string) string {
	name := e.name() + ": the agent "
	switch what {
	case "started":
		return name + "started"
	case "recorded":
		return name + "was " + strings.ToLower(e.Status)
	case "cancelled":
		return name + "was cancelled"
	case "turn":
		if e.Detail.Phase == "act" {
			return fmt.Sprintf("%scalls tools, turn %d", name, e.Detail.Turn)
		}
		return fmt.Sprintf("%sthinks, turn %d", name, e.Detail.Turn)
	}
	return name + what + e.reason()
}

// name is the step, or one item of it: build, or build[3].
func (e *Entry) name() string {
	switch {
	case e.Step == "":
		return "a task"
	case e.Item != nil:
		return fmt.Sprintf("%s[%d]", e.Step, *e.Item)
	}
	return e.Step
}

func (e *Entry) reason() string { return colon(e.Error) }

// colon adds the first line of what a person or a program wrote.
func colon(s string) string {
	s, _, _ = strings.Cut(strings.TrimSpace(s), "\n")
	if s == "" {
		return ""
	}
	if r := []rune(s); len(r) > maxReason {
		s = string(r[:maxReason-1]) + "…"
	}
	return ": " + s
}

func by(who string) string {
	switch who {
	case "":
		return ""
	case "timeout":
		return " because time ran out"
	}
	return " by " + who
}

func count(n int, what string) string {
	if n == 1 {
		return "1 " + what
	}
	return fmt.Sprintf("%d %ss", n, what)
}

func short(id uuid.UUID) string { return id.String()[:8] }
