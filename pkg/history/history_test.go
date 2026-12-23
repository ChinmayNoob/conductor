package history

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

var start = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// tape writes a history, an entry a second.
type tape struct{ entries []Entry }

func (h *tape) add(event, status string, adjust ...func(*Entry)) {
	n := len(h.entries) + 1
	e := Entry{Seq: int64(10 * n), At: start.Add(time.Duration(n) * time.Second), Event: event, Status: status}
	for _, f := range adjust {
		f(&e)
	}
	h.entries = append(h.entries, e)
}

func of(step string) func(*Entry)        { return func(e *Entry) { e.Step = step } }
func item(i int) func(*Entry)            { return func(e *Entry) { e.Item = &i } }
func task(id uuid.UUID) func(*Entry)     { return func(e *Entry) { e.TaskID = &id } }
func undo(id uuid.UUID) func(*Entry)     { return func(e *Entry) { e.CompensationTaskID = &id } }
func agent(id uuid.UUID) func(*Entry)    { return func(e *Entry) { e.AgentRunID = &id } }
func attempt(n int) func(*Entry)         { return func(e *Entry) { e.Attempt = n } }
func worker(n int64) func(*Entry)        { return func(e *Entry) { e.WorkerID = n } }
func because(s string) func(*Entry)      { return func(e *Entry) { e.Error = s } }
func detail(d Detail) func(*Entry)       { return func(e *Entry) { e.Detail = d } }
func (h *tape) seconds(n int) *time.Time { t := start.Add(time.Duration(n) * time.Second); return &t }

// saga is a run whose first step works and is undone because its second one
// fails, after a retry.
func saga() (h tape, charge, ship, refund uuid.UUID) {
	charge, ship, refund = uuid.New(), uuid.New(), uuid.New()
	h.add("run.started", "RUNNING")                                                         // 1
	h.add("task.queued", "QUEUED", task(charge))                                            // 2
	h.add("step.started", "RUNNING", of("charge"), task(charge))                            // 3
	h.add("task.picked", "QUEUED", task(charge), attempt(1))                                // 4
	h.add("task.started", "STARTED", task(charge), attempt(1), worker(7))                   // 5
	h.add("task.completed", "COMPLETED", task(charge), attempt(1), worker(7))               // 6
	h.add("step.completed", "COMPLETED", of("charge"), task(charge))                        // 7
	h.add("task.queued", "QUEUED", task(ship))                                              // 8
	h.add("step.started", "RUNNING", of("ship"), task(ship))                                // 9
	h.add("task.picked", "QUEUED", task(ship), attempt(1))                                  // 10
	h.add("task.started", "STARTED", task(ship), attempt(1), worker(8))                     // 11
	h.add("task.retrying", "QUEUED", task(ship), attempt(1), worker(8), because("no van"))  // 12
	h.add("task.picked", "QUEUED", task(ship), attempt(2), because("no van"))               // 13
	h.add("task.failed", "FAILED", task(ship), attempt(2), worker(9), because("no driver")) // 14
	h.add("step.failed", "FAILED", of("ship"), task(ship))                                  // 15
	h.add("run.compensating", "COMPENSATING", because("step ship failed: no driver"))       // 16
	h.add("task.queued", "QUEUED", task(refund))                                            // 17
	h.add("step.compensating", "COMPENSATING", of("charge"), task(charge), undo(refund))    // 18
	h.add("task.picked", "QUEUED", task(refund), attempt(1))                                // 19
	h.add("task.completed", "COMPLETED", task(refund), attempt(1), worker(7))               // 20
	h.add("step.compensated", "COMPENSATED", of("charge"), task(charge), undo(refund))      // 21
	h.add("run.failed", "FAILED", because("step ship failed: no driver"))                   // 22
	return
}

func TestReplayShowsEachMoment(t *testing.T) {
	h, charge, ship, refund := saga()
	at := func(n int) *Run { return Replay(h.entries[:n]) }

	if Replay(nil) != nil {
		t.Error("no entries make a run")
	}
	if r := at(1); r.Status != "RUNNING" || len(r.Steps) != 0 || r.Seq != 10 || !r.At.Equal(*h.seconds(1)) {
		t.Errorf("at first: %+v", r)
	}

	// The task exists before the step says it is its own.
	if r := at(2); r.Steps["charge"] != nil {
		t.Errorf("charge has started: %+v", r.Steps["charge"])
	}
	c := at(5).Steps["charge"]
	if c.Status != "RUNNING" || c.TaskStatus() != "STARTED" || c.Task.ID != charge || c.EndedAt != nil || !c.StartedAt.Equal(*h.seconds(3)) {
		t.Errorf("charge while it runs: %+v", c)
	}
	want := []Attempt{{Number: 1, Status: "STARTED", WorkerID: 7, PickedAt: *h.seconds(4), StartedAt: h.seconds(5)}}
	if !reflect.DeepEqual(c.Task.Attempts, want) {
		t.Errorf("its attempts are %+v", c.Task.Attempts)
	}

	// Between two attempts the task is queued, and says why.
	s := at(12).Steps["ship"]
	if s.Status != "RUNNING" || s.TaskStatus() != "QUEUED" || s.Error() != "no van" || len(s.Task.Attempts) != 1 || s.Task.Attempts[0].Status != "FAILED" {
		t.Errorf("ship before its retry: %+v, task %+v", s, s.Task)
	}
	s = at(22).Steps["ship"]
	want = []Attempt{
		{Number: 1, Status: "FAILED", WorkerID: 8, Error: "no van", PickedAt: *h.seconds(10), StartedAt: h.seconds(11), EndedAt: h.seconds(12)},
		{Number: 2, Status: "FAILED", WorkerID: 9, Error: "no driver", PickedAt: *h.seconds(13), EndedAt: h.seconds(14)},
	}
	if s.Task.ID != ship || !reflect.DeepEqual(s.Task.Attempts, want) {
		t.Errorf("ship's attempts are %+v", s.Task.Attempts)
	}

	r := at(18)
	c = r.Steps["charge"]
	if r.Status != "COMPENSATING" || r.Error != "step ship failed: no driver" || c.Status != "COMPENSATING" || c.Compensation.ID != refund ||
		c.Compensation.Status != "QUEUED" || c.TaskStatus() != "COMPLETED" {
		t.Errorf("while it is undone: %+v, charge %+v", r, c)
	}
	if c = at(22).Steps["charge"]; c.Status != "COMPENSATED" || !c.EndedAt.Equal(*h.seconds(7)) || len(c.Compensation.Attempts) != 1 {
		t.Errorf("charge in the end: %+v", c)
	}
}

func TestReplayWaitsItemsAndAgents(t *testing.T) {
	var h tape
	origin, id, tried := uuid.New(), uuid.New(), uuid.New()
	deadline := start.Add(time.Hour)
	h.add("run.started", "RUNNING", detail(Detail{From: &origin, FromStep: "ask"}))
	h.add("step.inherited", "COMPLETED", of("build"), detail(Detail{From: &origin}))
	h.add("step.waiting", "RUNNING", of("ask"), detail(Detail{Wait: "approval", Message: "Ship it?", Deadline: &deadline}))
	h.add("step.fanned_out", "", of("each"), detail(Detail{Items: 3}))
	h.add("step.started", "RUNNING", of("each"))
	h.add("item.started", "RUNNING", of("each"), item(0), task(tried))
	h.add("agent.started", "RUNNING", of("think"), agent(id), detail(Detail{Turn: 1, Phase: "think"}))
	h.add("step.started", "RUNNING", of("think"), agent(id))
	r := Replay(h.entries)
	if s := r.Steps["build"]; s.Status != "COMPLETED" || *s.InheritedFrom != origin || s.StartedAt != nil || s.EndedAt != nil {
		t.Errorf("build: %+v", s)
	}
	if s := r.Steps["ask"]; s.TaskStatus() != "" || *s.Wait != (Wait{Kind: "approval", Message: "Ship it?", Deadline: &deadline}) {
		t.Errorf("ask while it waits: %+v", s.Wait)
	}
	if got := r.Steps["each"].ItemCounts(); !reflect.DeepEqual(got, map[string]int{"RUNNING": 1, "PENDING": 2}) {
		t.Errorf("each has %v", got)
	}
	if s := r.Steps["think"]; s.TaskStatus() != "STARTED" || s.Agent.Turn != 1 || s.Agent.Phase != "think" {
		t.Errorf("think: %+v", s.Agent)
	}

	h.add("step.decided", "RUNNING", of("ask"), because("rejected by ada"), detail(Detail{Wait: "approval", Message: "Ship it?", Decision: "FAILED", By: "ada"}))
	h.add("step.failed", "FAILED", of("ask"), because("rejected by ada"))
	h.add("run.cancel_requested", "RUNNING")
	h.add("item.failed", "FAILED", of("each"), item(0), task(tried), because("no name"))
	h.add("agent.failed", "FAILED", of("think"), agent(id), because("too many turns"), detail(Detail{Turn: 4, Phase: "act", ToolCalls: 9}))
	r = Replay(h.entries)
	if s := r.Steps["ask"]; s.TaskStatus() != "FAILED" || s.Wait.By != "ada" || s.Error() != "rejected by ada" {
		t.Errorf("ask once decided: %+v", s)
	}
	if i := r.Steps["each"].Items[0]; i.Status != "FAILED" || i.Error() != "no name" || i.EndedAt == nil {
		t.Errorf("item 0: %+v", i)
	}
	if s := r.Steps["think"]; s.TaskStatus() != "FAILED" || s.Error() != "too many turns" || s.Agent.ToolCalls != 9 {
		t.Errorf("think: %+v", s.Agent)
	}
	if !r.CancelRequested || r.Status != "RUNNING" {
		t.Errorf("cancelling: %+v", r)
	}
}

// A task that is cancelled while it waits for its next attempt doesn't change
// how the last one ended.
func TestReplayCancelledBetweenAttempts(t *testing.T) {
	var h tape
	id := uuid.New()
	h.add("run.started", "RUNNING")
	h.add("step.started", "RUNNING", of("a"), task(id))
	h.add("task.cancelled", "CANCELLED", task(id)) // not picked even once
	if got := Replay(h.entries).Steps["a"].Task; got.Status != "CANCELLED" || len(got.Attempts) != 0 {
		t.Errorf("task: %+v", got)
	}
	h.entries = h.entries[:2]
	h.add("task.picked", "QUEUED", task(id), attempt(1))
	h.add("task.retrying", "QUEUED", task(id), attempt(1), because("boom"))
	h.add("task.cancelled", "CANCELLED", task(id), attempt(1), because("cancelled"))
	if got := Replay(h.entries).Steps["a"].Task; got.Status != "CANCELLED" || len(got.Attempts) != 1 || got.Attempts[0].Error != "boom" {
		t.Errorf("task: %+v", got)
	}
}

// Replaying never changes the entries, gives the same result every time, and
// survives a history that makes no sense.
func TestReplayIsPure(t *testing.T) {
	h, _, _, _ := saga()
	h.add("step.fanned_out", "", of("each"), detail(Detail{Items: 2}))
	h.add("item.failed", "FAILED", of("each"), item(1))
	r := rand.New(rand.NewPCG(1, 2))
	for range 200 {
		var entries []Entry
		for _, i := range r.Perm(len(h.entries))[:r.IntN(len(h.entries))+1] {
			entries = append(entries, h.entries[i])
		}
		before := append([]Entry(nil), entries...)
		once, twice := Replay(entries), Replay(entries)
		if !reflect.DeepEqual(once, twice) || !reflect.DeepEqual(entries, before) {
			t.Fatal("two replays of the same entries differ, or changed them")
		}
	}
}

// Two transactions at once: the one that began first changed the run last.
func TestReplayNeverGoesBackInTime(t *testing.T) {
	h, _, _, _ := saga()
	h.entries[5].At = *h.seconds(4) // charge completes "before" it starts
	run := Replay(h.entries[:6])
	a := run.Steps["charge"].Task.Attempts[0]
	if !run.At.Equal(*h.seconds(5)) || a.EndedAt.Before(*a.StartedAt) {
		t.Errorf("at %v the attempt is %+v", run.At, a)
	}
}

func TestText(t *testing.T) {
	from := uuid.MustParse("12345678-0000-0000-0000-000000000000")
	three := 3
	for want, e := range map[string]Entry{
		"the run started, forked from run 12345678 at step b": {Event: "run.started", Detail: Detail{From: &from, FromStep: "b"}},
		"recording began; the run was already compensating":   {Event: "run.recorded", Status: "COMPENSATING"},
		"the run failed: step a failed: x":                    {Event: "run.failed", Error: "step a failed: x"},
		"a kept its result from run 12345678":                 {Event: "step.inherited", Step: "a", Detail: Detail{From: &from}},
		"a was compensation failed":                           {Event: "step.recorded", Step: "a", Status: "COMPENSATION_FAILED"},
		"a could not be undone: exit 1":                       {Event: "step.compensation_failed", Step: "a", Error: "exit 1\nmore"},
		"a has 1 item":                                        {Event: "step.fanned_out", Step: "a", Detail: Detail{Items: 1}},
		"a was approved because time ran out":                 {Event: "step.decided", Step: "a", Detail: Detail{Wait: "approval", Decision: "COMPLETED", By: "timeout"}},
		"a was not approved: rejected by ada":                 {Event: "step.decided", Step: "a", Error: "rejected by ada", Detail: Detail{Wait: "approval", Decision: "FAILED", By: "ada"}},
		"a gave up waiting: no \"go\" signal":                 {Event: "step.decided", Step: "a", Error: "no \"go\" signal", Detail: Detail{Wait: "signal", Decision: "FAILED"}},
		"a stopped waiting":                                   {Event: "step.decided", Step: "a", Error: "cancelled", Detail: Detail{Wait: "signal", Decision: "CANCELLED"}},
		"a[3], tool call: attempt 2 failed: boom":             {Event: "task.failed", Step: "a", Item: &three, Attempt: 2, Error: "boom", Detail: Detail{Role: "tool"}},
		"undoing a: attempt 1 started on worker 9":            {Event: "task.started", Step: "a", Undo: true, Attempt: 1, WorkerID: 9},
		"a, listing the tools of docs: queued":                {Event: "task.queued", Step: "a", Detail: Detail{Role: "list", Call: "docs"}},
		"a: the agent thinks, turn 2":                         {Event: "agent.turn", Step: "a", Detail: Detail{Phase: "think", Turn: 2}},
		"a failed: " + strings.Repeat("é", 199) + "…":         {Event: "step.failed", Step: "a", Error: strings.Repeat("é", 300)},
		"comet.seen": {Event: "comet.seen"}, // from a newer version
	} {
		if got := e.Text(); got != want {
			t.Errorf("%s reads %q, want %q", e.Event, got, want)
		}
	}
}

func BenchmarkReplay(b *testing.B) {
	var h tape
	h.add("run.started", "RUNNING")
	for i := range 2000 {
		id, step := uuid.New(), fmt.Sprint("s", i)
		h.add("task.queued", "QUEUED", task(id))
		h.add("step.started", "RUNNING", of(step), task(id))
		h.add("task.picked", "QUEUED", task(id), attempt(1))
		h.add("task.completed", "COMPLETED", task(id), attempt(1), worker(1))
		h.add("step.completed", "COMPLETED", of(step), task(id))
	}
	for b.Loop() {
		Replay(h.entries)
	}
}
