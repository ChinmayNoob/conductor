package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	clean "github.com/ChinmayNoob/conductor/pkg/text"
	"github.com/google/uuid"
)

const (
	// How often a watched run is checked for changes, and how often once
	// nothing has happened for a while, e.g. while it waits for approval.
	watchPoll     = 300 * time.Millisecond
	watchPollText = 120 * time.Millisecond // while something is being written
	watchPollIdle = time.Second
	watchIdle     = 10 * time.Second

	// What ended this long before is told as well, so that a reader who had to
	// connect again misses nothing. It may hear some of it twice, and can tell
	// by the offset.
	watchPast = 10 * time.Second

	watchPing = 15 * time.Second // so proxies don't take a quiet stream for dead
	// A stream is closed after this long: its reader connects again, and so
	// shows that its key is still good.
	watchMax = 15 * time.Minute

	// A run's output is sent for this many tasks at once. A step may have a
	// thousand items, and every one is a call to a worker.
	watchTasks = 20
	// The most of an ended task's output to send, from its end.
	watchRest = 64 << 10
)

// outputJSON is what a task wrote since the last such event.
type outputJSON struct {
	Step       string    `json:"step"`
	Item       *int      `json:"item,omitempty"` // of a step with for_each
	Undo       bool      `json:"undo,omitempty"` // the step's compensation
	TaskID     uuid.UUID `json:"task_id"`
	Attempt    int       `json:"attempt"`
	Turn       int       `json:"turn,omitempty"` // an agent's call: its turn,
	Role       string    `json:"role,omitempty"` // llm, tool or list,
	ToolCallID string    `json:"tool_call_id,omitempty"`
	Offset     int64     `json:"offset"` // where in the attempt's output the text starts
	Text       string    `json:"text"`
}

// handleWorkflowEvents follows a run: its state whenever that changes, and
// the output of its tasks while they run, as server-sent events:
//
//	curl -N -H "Authorization: Bearer $KEY" "$API/v1/workflows/$ID/events"
//
// The run is polled rather than announced: only watched runs cost anything,
// and each a fraction of a millisecond per check.
func (s *Server) handleWorkflowEvents(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid workflow ID")
		return
	}
	run, err := s.loadWorkflow(r.Context(), namespace(r), id)
	if err != nil {
		s.internalError(w, "Failed to get workflow", err)
		return
	}
	if run == nil {
		writeError(w, http.StatusNotFound, "workflow not found")
		return
	}

	ctx, cancel := s.streaming(w, r, "text/event-stream")
	defer cancel()
	ctx, cancelMax := context.WithTimeout(ctx, watchMax)
	defer cancelMax()
	flush := http.NewResponseController(w).Flush
	var shown []byte // the state last sent
	send := func(event string, v any) {
		b, err := json.Marshal(v)
		if err != nil {
			s.log.Error("Failed to encode an event", "error", err)
			return
		}
		if event == "run" {
			if bytes.Equal(b, shown) {
				return
			}
			shown = b
		}
		_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b)
	}

	var tail *tailer
	if q := r.URL.Query().Get("output"); q != "false" && q != "0" {
		tail = &tailer{s: s, run: id, reading: map[uuid.UUID]*reading{}, seen: map[uuid.UUID]int{}}
	}
	// The first token is from after this state was read, so the first check,
	// which comes at once, misses nothing.
	send("run", run)
	last, lastSent, lastChange, wrote := "", time.Now(), time.Now(), 0
	for {
		_ = flush()
		if last == "" {
			// Also a finished run gets a first look: its end may be news.
		} else if run.Status == db.WorkflowCompleted || run.Status == db.WorkflowFailed || run.Status == db.WorkflowCancelled {
			return
		}
		wait := watchPoll
		if wrote > 0 {
			wait = watchPollText
		} else if time.Since(lastChange) > watchIdle {
			wait = watchPollIdle
		}
		if last != "" && !sleepCtx(ctx, wait) {
			return
		}

		token, now, err := s.db.WatchToken(ctx, id)
		if err != nil || token == "" {
			return // the reader connects again, or learns that the run is gone
		}
		changed := token != last
		// Output goes first: a step's last words, then its end.
		wrote = 0
		if tail != nil {
			wrote = tail.read(ctx, now, changed, func(o outputJSON) { send("output", o) })
		}
		if changed {
			if run, err = s.loadWorkflow(ctx, run.Namespace, id); err != nil || run == nil {
				return
			}
			send("run", run)
			last = token
		}
		switch {
		case changed || wrote > 0:
			lastSent, lastChange = time.Now(), time.Now()
		case time.Since(lastSent) > watchPing:
			_, _ = io.WriteString(w, ": still here\n\n")
			lastSent = time.Now()
		}
	}
}

// tailer collects the output of a run's tasks.
type tailer struct {
	s       *Server
	run     uuid.UUID
	since   time.Time              // what ended before is old news
	reading map[uuid.UUID]*reading // on a worker, or were at the last look
	seen    map[uuid.UUID]int      // the last attempt whose output was sent to its end
}

type reading struct {
	db.RunTask
	offset int64
}

// read sends what the tasks wrote since the last time, and returns to how
// many it applied. changed is whether the run's state did.
func (t *tailer) read(ctx context.Context, now time.Time, changed bool, send func(outputJSON)) int {
	if t.since.IsZero() {
		t.since = now.Add(-watchPast)
	}
	running := map[uuid.UUID]bool{}
	var ended []db.RunTask
	if changed {
		// Look back a little: a task's end is dated when its transaction
		// began, which is before others can see it.
		tasks, err := t.s.db.RunTasks(ctx, t.run, t.since.Add(-5*time.Second), watchTasks)
		if err != nil {
			return 0
		}
		t.since = now
		for _, task := range tasks {
			switch had := t.reading[task.ID]; {
			case !task.Running:
				ended = append(ended, task)
			case had != nil && had.Attempt == task.Attempt:
				running[task.ID] = true
			case had == nil && len(t.reading) >= watchTasks:
				// Enough at once: it may get a turn when another ends.
			default:
				t.reading[task.ID] = &reading{RunTask: task}
				running[task.ID] = true
			}
		}
	} else {
		for id := range t.reading {
			running[id] = true
		}
	}

	wrote := 0
	emit := func(r *reading, said string) {
		if said == "" {
			return
		}
		wrote++
		send(outputJSON{Step: r.Step, Item: r.Item, Undo: r.Undo, TaskID: r.ID, Attempt: r.Attempt, Turn: r.AgentTurn,
			Role: r.AgentRole, ToolCallID: r.ToolCallID, Offset: r.offset, Text: said})
	}
	// What a task still had to say when it ended is stored with it.
	finish := func(r *reading) {
		if t.seen[r.ID] >= r.Attempt {
			return
		}
		task, err := t.s.db.GetTask(ctx, r.ID)
		if err != nil || task == nil || task.PickedAt != nil && !task.Status.Terminal() {
			return
		}
		if task.Attempt == r.Attempt {
			text := rest(task.Output, r.offset)
			if len(text) > watchRest {
				const gap = "[…]\n"
				cut := runeStart(text, len(text)-watchRest)
				text = gap + text[cut:]
				r.offset += int64(cut - len(gap))
			}
			emit(r, text)
		}
		t.seen[r.ID] = r.Attempt
	}

	// Last words come before the first ones of what started after them.
	for id, r := range t.reading {
		if !running[id] {
			finish(r)
			delete(t.reading, id)
		}
	}
	for _, task := range ended {
		finish(&reading{RunTask: task}) // over before it was noticed
	}
	t.readRunning(ctx, running, emit)
	return wrote
}

// readRunning asks the workers for the new output of running tasks.
func (t *tailer) readRunning(ctx context.Context, running map[uuid.UUID]bool, emit func(*reading, string)) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	var mu sync.Mutex
	for id := range running {
		r := t.reading[id]
		wg.Go(func() {
			resp, err := t.s.coordinator.GetTaskOutput(ctx, &grpcapi.TaskOutputRequest{
				TaskId: r.ID.String(), Attempt: int32(r.Attempt), Offset: r.offset,
			})
			if err != nil || !resp.Running {
				return
			}
			// A character may still be half written: leave it for next time.
			whole := wholeRunes(resp.Data)
			mu.Lock()
			defer mu.Unlock()
			// As it will be stored; JSON would put three bytes in the place
			// of one that isn't text, and offsets count bytes.
			emit(r, clean.Clean(string(whole)))
			r.offset = resp.NextOffset - int64(len(resp.Data)-len(whole))
		})
	}
	wg.Wait()
}

// wholeRunes returns b without a character cut off at its end.
func wholeRunes(b []byte) []byte {
	for i := 1; i < utf8.UTFMax && i <= len(b); i++ {
		if c := b[len(b)-i]; utf8.RuneStart(c) {
			if !utf8.FullRune(b[len(b)-i:]) {
				return b[:len(b)-i]
			}
			break
		}
	}
	return b
}

// runeStart returns the first position from i on where a character starts.
func runeStart(s string, i int) int {
	for i < len(s) && !utf8.RuneStart(s[i]) {
		i++
	}
	return i
}
