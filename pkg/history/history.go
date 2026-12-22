// Package history turns the recorded changes of a workflow run back into what
// the run looked like at any of them.
//
// Postgres records the changes itself, with triggers (see migration 0019).
// Replaying them is a pure function: it needs no database, and the same
// entries always give the same state.
package history

import (
	"strings"
	"time"

	"github.com/google/uuid"
)

// Entry is one change of a run. It says what the changed thing is like from
// then on, not what it was before.
type Entry struct {
	Seq int64     // orders the entries; the numbers of one run have gaps
	At  time.Time // when the transaction that made the change began
	// Event is what happened to what: run.started, step.completed,
	// item.failed, task.retrying, agent.turn, signal.received.
	Event  string
	Status string // of the run, step, item, task or agent, from now on
	// Step is the step it is about, and Item its item. For a task they are
	// the ones it belongs to: Replay finds that out by itself.
	Step string
	Item *int
	Undo bool // the task compensates the step

	TaskID             *uuid.UUID
	CompensationTaskID *uuid.UUID // of a step or item, once it is being undone
	AgentRunID         *uuid.UUID
	Attempt            int
	WorkerID           int64
	Error              string // cut short if it is long
	Detail             Detail
}

// Detail is what only some events have. The triggers write it as JSON.
type Detail struct {
	// Steps that wait, and how it was decided.
	Wait     string     `json:"wait,omitempty"` // approval or signal
	Message  string     `json:"message,omitempty"`
	Deadline *time.Time `json:"deadline,omitempty"`
	Decision string     `json:"decision,omitempty"` // COMPLETED, FAILED or CANCELLED
	By       string     `json:"by,omitempty"`
	// Forks, and the steps they inherit.
	From     *uuid.UUID `json:"from,omitempty"`
	FromStep string     `json:"from_step,omitempty"`

	// Steps of code: what they are, and what they do. For its tasks, see
	// below; Due is also for step.retrying.
	Kind string `json:"kind,omitempty"` // run, sleep, approval, signal or task

	Items         int        `json:"items,omitempty"`           // step.fanned_out
	NothingToUndo bool       `json:"nothing_to_undo,omitempty"` // step.compensated
	Due           *time.Time `json:"due,omitempty"`             // task.retrying: not before
	Signal        string     `json:"signal,omitempty"`          // signal.received
	// Agents, and their tasks. The turns of code have a number and a role too.
	Turn      int    `json:"turn,omitempty"`
	Phase     string `json:"phase,omitempty"`
	ToolCalls int    `json:"tool_calls,omitempty"`
	Role      string `json:"role,omitempty"`
	Call      string `json:"call,omitempty"`
}

// Recording says how much of a run its history covers.
type Recording string

const (
	// RecordedFull is a history from the run's first moment.
	RecordedFull Recording = "full"
	// RecordedPartial is one that begins in the middle: the run was going
	// when Conductor was upgraded to a version that records history.
	RecordedPartial Recording = "partial"
	// RecordedNone is a run that had finished by then.
	RecordedNone Recording = "none"
)

// RecordingOf tells from the first event of a history.
func RecordingOf(first string) Recording {
	switch first {
	case "":
		return RecordedNone
	case "run.started":
		return RecordedFull
	}
	return RecordedPartial
}

// Run is a run at one moment of its history.
type Run struct {
	Seq             int64
	At              time.Time
	Status          string
	CancelRequested bool
	Error           string
	// Steps by name. One that isn't there had not left PENDING.
	Steps map[string]*Step

	tasks  map[uuid.UUID]*Task
	agents map[uuid.UUID]*Agent
}

// Step is a step at that moment. An Item is one of a step with for_each.
type Step struct {
	Item
	Items []Item // with for_each
	Wait  *Wait
	// InheritedFrom is the run whose result a forked run took over.
	InheritedFrom *uuid.UUID
	// Of a step of code: how often its function was called, and when it will
	// be again after it failed.
	Attempt int
	RetryAt *time.Time
}

type Item struct {
	Status       string
	StartedAt    *time.Time
	EndedAt      *time.Time // of its work; undoing it comes later
	Task         *Task
	Compensation *Task
	Agent        *Agent
	reason       string
}

// Error is why the step or item failed, or why its task is being retried.
func (i *Item) Error() string {
	switch {
	case i.Task != nil && i.Task.Error != "":
		return i.Task.Error
	case i.reason != "":
		return i.reason
	case i.Agent != nil:
		return i.Agent.Error
	}
	return ""
}

// HasResult reports whether the step or item had completed, and so had its
// outputs, even if it was undone since.
func (i *Item) HasResult() bool {
	switch i.Status {
	case "COMPLETED", "COMPENSATING", "COMPENSATED", "COMPENSATION_FAILED":
		return true
	}
	return false
}

// TaskStatus is how the work of the step goes: the status of its task or
// agent, or the decision it waited for. It is empty until there is one.
func (s *Step) TaskStatus() string {
	switch {
	case s.Wait != nil:
		return s.Wait.Decision
	case s.Agent != nil && s.Agent.Status == "RUNNING":
		return "STARTED"
	case s.Agent != nil:
		return s.Agent.Status
	case s.Task != nil:
		return s.Task.Status
	}
	return ""
}

// ItemCounts counts the step's items by status.
func (s *Step) ItemCounts() map[string]int {
	if len(s.Items) == 0 {
		return nil
	}
	counts := make(map[string]int)
	for i := range s.Items {
		counts[s.Items[i].Status]++
	}
	return counts
}

// Wait is what a waiting step waits for.
type Wait struct {
	Kind     string
	Message  string
	Deadline *time.Time
	Decision string // "" while it waits
	By       string
}

type Agent struct {
	ID        uuid.UUID
	Status    string
	Error     string
	Turn      int
	Phase     string
	ToolCalls int
}

type Task struct {
	ID              uuid.UUID
	Status          string
	CancelRequested bool
	Error           string
	Attempts        []Attempt
}

// Attempt is one time a task was handed out. A task that waits for its first
// has none.
type Attempt struct {
	Number    int
	Status    string // QUEUED while it is on its way to a worker
	WorkerID  int64
	Error     string
	PickedAt  time.Time
	StartedAt *time.Time
	EndedAt   *time.Time
}

// Replay returns the run as it was after the last of the entries, which must
// be a run's first ones, in order. Without any it returns nil.
func Replay(entries []Entry) *Run {
	if len(entries) == 0 {
		return nil
	}
	r := &Run{Steps: make(map[string]*Step), tasks: make(map[uuid.UUID]*Task), agents: make(map[uuid.UUID]*Agent)}
	for _, e := range entries {
		// An entry has the time its transaction began. Of two at once, the
		// later change can have the earlier time; nothing should seem to end
		// before it started.
		if e.At.Before(r.At) {
			e.At = r.At
		}
		r.apply(&e)
	}
	return r
}

func (r *Run) apply(e *Entry) {
	r.Seq, r.At = e.Seq, e.At
	subject, what, _ := strings.Cut(e.Event, ".")
	switch subject {
	case "run":
		r.applyRun(e, what)
	case "step":
		r.applyStep(e, what)
	case "item":
		// An item without a list to be in can only be a damaged history.
		if s := r.step(e.Step); e.Item != nil && *e.Item >= 0 && *e.Item < len(s.Items) {
			r.follow(&s.Items[*e.Item], e)
		}
	case "task":
		if e.TaskID != nil {
			r.task(*e.TaskID).apply(e, what)
		}
	case "agent":
		if e.AgentRunID != nil {
			a := r.agent(*e.AgentRunID)
			a.Status, a.Error = e.Status, e.Error
			a.Turn, a.Phase, a.ToolCalls = e.Detail.Turn, e.Detail.Phase, e.Detail.ToolCalls
		}
	}
	// A signal changes nothing by itself: the step it reaches is decided.
}

func (r *Run) applyRun(e *Entry, what string) {
	r.Status = e.Status
	if what == "cancel_requested" {
		r.CancelRequested = true
		return
	}
	r.Error = e.Error
}

func (r *Run) applyStep(e *Entry, what string) {
	s := r.step(e.Step)
	if what == "fanned_out" {
		s.Items = make([]Item, e.Detail.Items)
		for i := range s.Items {
			s.Items[i].Status = "PENDING"
		}
		return
	}
	r.follow(&s.Item, e)
	if d := e.Detail; d.Wait != "" {
		s.Wait = &Wait{Kind: d.Wait, Message: d.Message, Deadline: d.Deadline, Decision: d.Decision, By: d.By}
	}
	s.Attempt, s.RetryAt = max(s.Attempt, e.Attempt), nil
	if what == "retrying" {
		s.RetryAt = e.Detail.Due
	}
	if what == "inherited" {
		s.InheritedFrom = e.Detail.From
		// It took no time here.
		s.StartedAt, s.EndedAt = nil, nil
	}
}

// follow brings a step or an item to what the entry says.
func (r *Run) follow(i *Item, e *Entry) {
	at := e.At
	switch e.Status {
	case "RUNNING":
		if i.StartedAt == nil {
			i.StartedAt = &at
		}
	case "COMPLETED", "FAILED", "CANCELLED":
		if i.EndedAt == nil {
			i.EndedAt = &at
		}
	}
	i.Status, i.reason = e.Status, e.Error
	if e.TaskID != nil {
		i.Task = r.task(*e.TaskID)
	}
	if e.CompensationTaskID != nil {
		i.Compensation = r.task(*e.CompensationTaskID)
	}
	if e.AgentRunID != nil {
		i.Agent = r.agent(*e.AgentRunID)
	}
}

func (t *Task) apply(e *Entry, what string) {
	t.Status, t.Error = e.Status, e.Error
	at := e.At
	switch what {
	case "cancel_requested":
		t.CancelRequested = true
		return
	case "queued":
		return
	case "requeued":
		// No worker had it, but its number is used up.
		if a := t.attempt(e); a != nil {
			a.Status, a.EndedAt, a.Error = "CANCELLED", &at, "no worker took it"
		}
		return
	}
	if what == "recorded" && e.Status == "QUEUED" {
		return // it waits, or is on its way: its next entry tells
	}
	a := t.attempt(e)
	if a == nil {
		return
	}
	a.Status = e.Status
	if e.WorkerID != 0 {
		a.WorkerID = e.WorkerID
	}
	switch what {
	case "picked":
	case "started":
		a.StartedAt = &at
	case "retrying":
		a.Status, a.Error, a.EndedAt = "FAILED", e.Error, &at
	case "completed", "failed", "cancelled":
		a.Error, a.EndedAt = e.Error, &at
	}
}

// attempt returns the entry's attempt of the task: the last, or a new one. It
// is nil for a task that ended before anything picked it.
func (t *Task) attempt(e *Entry) *Attempt {
	if e.Attempt == 0 {
		return nil
	}
	if n := len(t.Attempts); n > 0 && t.Attempts[n-1].Number == e.Attempt {
		if t.Attempts[n-1].EndedAt != nil {
			return nil // cancelled while it waited for the next one
		}
		return &t.Attempts[n-1]
	}
	t.Attempts = append(t.Attempts, Attempt{Number: e.Attempt, PickedAt: e.At})
	return &t.Attempts[len(t.Attempts)-1]
}

func (r *Run) step(name string) *Step {
	s := r.Steps[name]
	if s == nil {
		s = &Step{Item: Item{Status: "PENDING"}}
		r.Steps[name] = s
	}
	return s
}

func (r *Run) task(id uuid.UUID) *Task {
	t := r.tasks[id]
	if t == nil {
		t = &Task{ID: id}
		r.tasks[id] = t
	}
	return t
}

func (r *Run) agent(id uuid.UUID) *Agent {
	a := r.agents[id]
	if a == nil {
		a = &Agent{ID: id}
		r.agents[id] = a
	}
	return a
}
