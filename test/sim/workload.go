package sim

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/webhook"
	"github.com/ChinmayNoob/conductor/pkg/worker"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
)

// shape is how big a world is.
type shape struct {
	coordinators, apis int
	slots              []int // of each worker
	code               int   // processes with workflows as code
}

func makeShape(seed uint64) shape {
	r := chance(seed, "shape")
	s := shape{coordinators: 2 + r.IntN(2), apis: 1 + r.IntN(2)}
	for range 2 + r.IntN(3) {
		s.slots = append(s.slots, 1+r.IntN(4))
	}
	s.code = 1 + r.IntN(3)
	return s
}

func (s shape) totalSlots() int {
	n := 0
	for _, k := range s.slots {
		n += k
	}
	return n
}

func (s shape) String() string {
	return fmt.Sprintf("%d coordinators, %d workers with %v slots, %d API servers, %d processes with code", s.coordinators, len(s.slots), s.slots, s.apis, s.code)
}

// --- what tasks do ---

// job is what a task pretends to do, written in its command.
type job struct {
	Do   string `json:"do"`             // what it is, e.g. charge
	Ms   int    `json:"ms"`             // how long it takes
	Fail int    `json:"fail,omitempty"` // how many attempts in a hundred fail
	Hang int    `json:"hang,omitempty"` // how many never end by themselves
}

func (j job) command() string {
	b, _ := json.Marshal(j)
	return string(b)
}

// execution is one attempt of a task that really ran on a worker.
type execution struct {
	task       string
	attempt    int
	where      string // the process
	job        job
	start, end time.Duration // end is 0 while it runs
	outcome    string        // done, failed, stopped (killed or timed out), cut (its worker died)
	output     string
}

// execute returns the executor of a worker: it runs jobs, and writes down
// what really happened, whatever anyone is told about it.
func (w *World) execute(p *process) worker.Executor {
	return func(ctx context.Context, t *grpcapi.TaskRequest) (string, map[string]string, error) {
		if t.Type == workflow.TypeLLM {
			return w.think(ctx, p, t)
		}
		var j job
		if err := json.Unmarshal([]byte(t.Data), &j); err != nil {
			return "", nil, fmt.Errorf("not a job: %w", err)
		}
		out := ""
		err := w.work(ctx, p, t, j, func(attempt int) string {
			out = fmt.Sprintf("%s by attempt %d", j.Do, attempt)
			return out
		})
		switch {
		case errors.Is(err, errWentWrong):
			return "it went wrong", nil, err
		case err != nil:
			return "", nil, err
		}
		return out, map[string]string{"receipt": j.Do + "-" + strconv.Itoa(int(t.Attempt))}, nil
	}
}

var errWentWrong = errors.New("exit status 1")

// work takes the time of a job and lets it meet its fate. If it gets to its
// end, done says what its output is.
func (w *World) work(ctx context.Context, p *process, t *grpcapi.TaskRequest, j job, done func(attempt int) string) error {
	x := &execution{task: t.TaskId, attempt: int(t.Attempt), where: p.name, job: j, start: w.since()}
	w.mu.Lock()
	w.runs = append(w.runs, x)
	w.mu.Unlock()
	end := func(outcome string) {
		w.mu.Lock()
		x.end, x.outcome = w.since(), outcome
		w.mu.Unlock()
	}

	r := chance(w.seed, "job", t.TaskId, t.Attempt)
	takes := time.Duration(j.Ms) * time.Millisecond
	if r.IntN(100) < j.Hang {
		takes = 24 * time.Hour
	}
	fails := r.IntN(100) < j.Fail
	if fails {
		takes = time.Duration(r.Int64N(int64(takes) + 1))
	}
	switch err := w.pause(ctx, p, takes); {
	case errors.Is(err, errDead):
		end("cut")
		return err
	case errors.Is(err, context.DeadlineExceeded):
		end("stopped")
		return errors.New("task timed out")
	case err != nil:
		end("stopped")
		return err
	case fails:
		end("failed")
		return errWentWrong
	}
	x.output = done(x.attempt)
	end("done")
	return nil
}

// --- what users do ---

// wish is something a user wants from the API, and keeps asking for until it
// is answered. That is safe: submissions carry idempotency keys.
type wish struct {
	at           time.Duration
	method, path string
	body         map[string]any
	key          string // idempotency key
	cancelAfter  time.Duration
	signalAfter  time.Duration
	forks        *wish // the run to fork, once it has ended
	forkStep     int   // which of its steps to start anew from, counted round
	code         bool  // a run of a function

	id        string // once accepted
	cancelled bool   // the API said it cancelled it
	moot      bool   // there turned out to be nothing to fork
}

// definition is a workflow the users run, as they wrote it.
type definition struct {
	name  string
	steps []step
}

type step struct {
	name       string
	after      []string
	compensate bool
	fanOut     int    // items of a for_each
	waitsFor   string // "signal" or "approval": then it has no task
	doomed     bool
	program    string // what it runs in a sandbox
	filesFrom  string // the step whose files that starts with
	thinks     bool   // it is an agent, which writes programs
}

const narrowLimit = 2 // tasks of the queue "narrow" that may run at once

// makeDefinitions writes a few workflows: a random graph of steps each, most
// with something to undo.
func makeDefinitions(seed uint64) []definition {
	r := chance(seed, "definitions")
	var defs []definition
	for i := range 3 {
		d := definition{name: fmt.Sprintf("saga-%d", i+1)}
		names := []string{"validate", "reserve", "charge", "pack", "ship", "notify"}[:3+r.IntN(4)]
		for j, name := range names {
			s := step{name: name, compensate: r.IntN(4) > 0}
			for _, earlier := range names[:j] {
				if r.IntN(j+1) == 0 || (j == len(names)-1 && r.IntN(2) == 0) {
					s.after = append(s.after, earlier)
				}
			}
			switch {
			case j > 0 && r.IntN(6) == 0:
				s.fanOut = 2 + r.IntN(4)
			case j > 0 && r.IntN(5) == 0:
				s.waitsFor, s.compensate = []string{"signal", "approval"}[r.IntN(2)], false
			}
			d.steps = append(d.steps, s)
		}
		if i > 0 && r.IntN(3) > 0 { // some sagas always fail, late
			last := &d.steps[len(d.steps)-1]
			last.doomed, last.waitsFor = true, ""
		}
		defs = append(defs, d)
	}
	return append(defs, coder)
}

func (d definition) body(seed uint64) map[string]any {
	var steps []any
	for _, s := range d.steps {
		r := chance(seed, "step", d.name, s.name)
		m := map[string]any{"name": s.name}
		if len(s.after) > 0 {
			m["depends_on"] = s.after
		}
		switch s.waitsFor {
		case "signal":
			m["type"], m["signal"] = "signal", map[string]any{"name": "go-" + s.name}
		case "approval": // nobody comes, so the leader has to decide in time
			m["type"], m["approval"] = "approval", map[string]any{"message": "fine?", "timeout": fmt.Sprintf("%ds", 3+r.IntN(20)), "on_timeout": "approve"}
		}
		if s.program != "" || s.thinks {
			s.sandbox(m)
		}
		if s.waitsFor != "" || s.program != "" || s.thinks {
			steps = append(steps, m)
			continue
		}
		j := job{Do: s.name, Ms: 100 + r.IntN(5000), Fail: []int{0, 10, 30}[r.IntN(3)]}
		m["retries"], m["retry_delay"], m["timeout"] = 3, "1s", "45s"
		if s.doomed {
			j.Fail, m["retries"] = 100, r.IntN(2)
		}
		m["run"] = j.command()
		if s.fanOut > 0 {
			var items []any
			for i := range s.fanOut {
				items = append(items, fmt.Sprintf("item-%d", i))
			}
			m["for_each"], m["max_parallel"] = items, 1+r.IntN(s.fanOut)
		}
		if s.compensate {
			m["compensate"] = job{Do: "undo " + s.name, Ms: 100 + r.IntN(2000), Fail: []int{0, 0, 20}[r.IntN(3)]}.command()
		}
		steps = append(steps, m)
	}
	def := map[string]any{"name": d.name, "steps": steps}
	if d.name == coder.name {
		def["inputs"] = map[string]any{"who": map[string]any{"required": true}}
	}
	return def
}

func makeWishes(seed uint64, until time.Duration) []*wish {
	r := chance(seed, "wishes")
	when := func() time.Duration {
		return (2*time.Second + time.Duration(r.Int64N(int64(until)))).Round(time.Microsecond)
	}
	var out []*wish
	for i := range 15 + r.IntN(35) {
		j := job{Do: "work", Ms: int(r.ExpFloat64() * 4000), Fail: []int{0, 0, 15, 50}[r.IntN(4)]}
		if r.IntN(12) == 0 {
			j.Hang = 60
		}
		body := map[string]any{
			"command": j.command(), "max_retries": r.IntN(4), "retry_delay_seconds": 1 + r.IntN(3),
			"timeout_seconds": 15 + r.IntN(30), "priority": 1 + r.IntN(10),
		}
		if r.IntN(4) == 0 {
			body["queue"] = "narrow"
		}
		if r.IntN(8) == 0 {
			body["delay_seconds"] = 1 + r.IntN(20)
		}
		x := &wish{at: when(), method: "POST", path: "/v1/tasks", body: body, key: fmt.Sprintf("task-%d", i)}
		if r.IntN(10) == 0 {
			x.cancelAfter = time.Duration(1 + r.Int64N(int64(12*time.Second)))
		}
		out = append(out, x)
	}
	for i := range 4 + r.IntN(8) {
		x := &wish{
			at: when(), method: "POST", path: "/v1/workflows", key: fmt.Sprintf("run-%d", i),
			body:        map[string]any{"workflow": fmt.Sprintf("saga-%d", 1+r.IntN(3))},
			signalAfter: time.Duration(1 + r.Int64N(int64(20*time.Second))),
		}
		if r.IntN(6) == 0 {
			x.cancelAfter = time.Duration(1 + r.Int64N(int64(25*time.Second)))
		}
		out = append(out, x)
	}
	r = chance(seed, "coders")
	for i := range 1 + r.IntN(4) {
		key := fmt.Sprintf("coder-%d", i)
		x := &wish{at: when(), method: "POST", path: "/v1/workflows", key: key,
			body: map[string]any{"workflow": coder.name, "input": map[string]any{"who": key}}}
		if r.IntN(8) == 0 {
			x.cancelAfter = time.Duration(1 + r.Int64N(int64(25*time.Second)))
		}
		out = append(out, x)
	}
	// Some want a run again from one of its steps, however it ended.
	r = chance(seed, "forks")
	for _, x := range slices.Clone(out) {
		if x.isRun() && r.IntN(3) == 0 {
			out = append(out, &wish{
				at: x.at, method: "POST", key: "fork-of-" + x.key, forks: x, forkStep: r.IntN(12),
				signalAfter: time.Duration(1 + r.Int64N(int64(20*time.Second))),
			})
		}
	}
	return out
}

func (x *wish) isRun() bool { return x.forks != nil || x.path == "/v1/workflows" }

// workflow is the name of the workflow that a run is of.
func (x *wish) workflow() string {
	if x.forks != nil {
		return x.forks.workflow()
	}
	name, _ := x.body["workflow"].(string)
	return name
}

// users are everyone who calls the API.
type users struct {
	w    *World
	p    *process
	apis []*node
	wait sync.WaitGroup

	mu      sync.Mutex
	refused []string
}

// ask sends a request until it is answered, and returns the answer.
func (u *users) ask(method, path string, body any) (int, map[string]any) {
	return u.askWith(method, path, body, nil)
}

func (u *users) askWith(method, path string, body any, headers http.Header) (int, map[string]any) {
	backoff := 500 * time.Millisecond
	for try := 0; ; try++ {
		n := u.apis[try%len(u.apis)]
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		code, b, err := u.w.request(ctx, u.p, n, method, path, body, headers)
		cancel()
		if err == nil && code < 500 && code != 429 {
			var m map[string]any
			_ = json.Unmarshal(b, &m)
			return code, m
		}
		if u.w.pause(context.Background(), u.p, backoff) != nil {
			return 0, nil
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

func (u *users) complain(format string, args ...any) {
	u.mu.Lock()
	u.refused = append(u.refused, fmt.Sprintf(format, args...))
	u.mu.Unlock()
}

// grant carries out one wish and what follows from it.
func (u *users) grant(x *wish, defs []definition) {
	w := u.w
	if w.pause(context.Background(), u.p, x.at-w.since()) != nil {
		return
	}
	body := make(map[string]any)
	for k, v := range x.body {
		body[k] = v
	}
	body["idempotency_key"] = x.key
	var steps []step
	if x.isRun() && !x.code {
		steps = defs[slices.IndexFunc(defs, func(d definition) bool { return d.name == x.workflow() })].steps
	}
	path := x.path
	if x.forks != nil {
		original := u.ended(x.forks)
		if original == "" {
			return
		}
		if x.code {
			var ok bool
			if body["from_step"], ok = u.someStep(original, x.forkStep); !ok {
				u.mu.Lock()
				x.moot = true // it was cancelled before it did anything
				u.mu.Unlock()
				return
			}
		} else {
			body["from_step"] = steps[x.forkStep%len(steps)].name
		}
		path = "/v1/workflows/" + original + "/fork"
	}
	code, m := u.ask(x.method, path, body)
	id, _ := m["id"].(string)
	if code == 0 {
		return
	}
	if code >= 300 || id == "" {
		u.complain("%s %s (%s) was refused: %d %v", x.method, path, x.key, code, m)
		return
	}
	u.mu.Lock()
	x.id = id
	u.mu.Unlock()
	w.say("users", "%s accepted: %s", x.key, id)

	var after sync.WaitGroup
	for _, s := range steps {
		if s.waitsFor != "signal" {
			continue
		}
		after.Go(func() {
			if w.pause(context.Background(), u.p, x.signalAfter) == nil {
				u.ask("POST", "/v1/workflows/"+id+"/signals/go-"+s.name, map[string]any{"by": "users"})
			}
		})
	}
	if x.code {
		after.Go(func() { u.signalOften(id, max(x.signalAfter, 5*time.Second)) })
	}
	if x.cancelAfter > 0 && w.pause(context.Background(), u.p, x.cancelAfter) == nil {
		code, _ := u.ask("POST", x.path+"/"+id+"/cancel", nil)
		w.say("users", "asked to cancel %s: %d", id, code)
		u.mu.Lock()
		x.cancelled = code == 200
		u.mu.Unlock()
	}
	after.Wait()
}

// signalOften signals a run of a function until it has ended: nobody knows
// beforehand how many signals it will wait for.
func (u *users) signalOften(id string, every time.Duration) {
	for u.w.pause(context.Background(), u.p, every) == nil {
		_, m := u.ask("GET", "/v1/workflows/"+id, nil)
		switch m["status"] {
		case "RUNNING":
			u.ask("POST", "/v1/workflows/"+id+"/signals/go", map[string]any{"by": "users"})
		case "COMPLETED", "FAILED", "CANCELLED", nil:
			return
		}
	}
}

// someStep names a step of a run of a function, which only the run knows.
func (u *users) someStep(id string, n int) (string, bool) {
	_, m := u.ask("GET", "/v1/workflows/"+id, nil)
	steps, _ := m["steps"].([]any)
	if len(steps) == 0 {
		return "", false
	}
	step, _ := steps[n%len(steps)].(map[string]any)
	name, ok := step["name"].(string)
	return name, ok
}

// ended waits for a run to end and returns its ID, or nothing if the world
// ends first.
func (u *users) ended(x *wish) string {
	for {
		u.mu.Lock()
		id := x.id
		u.mu.Unlock()
		if id != "" {
			_, m := u.ask("GET", "/v1/workflows/"+id, nil)
			switch m["status"] {
			case "COMPLETED", "FAILED", "CANCELLED":
				return id
			}
		}
		if u.w.pause(context.Background(), u.p, 2*time.Second) != nil {
			return ""
		}
	}
}

// --- events from other services ---

const hookSecret = "a-secret-only-the-simulation-knows"

// event is something another service reports to the webhook, which has to
// start one run however often it is reported.
type event struct {
	n     int
	at    time.Duration
	again time.Duration // when it is reported once more; 0 is never
}

func makeEvents(seed uint64, until time.Duration) []event {
	r := chance(seed, "events")
	var out []event
	for i := range r.IntN(12) {
		e := event{n: i + 1, at: between(r, 2*time.Second, until)}
		if r.IntN(2) == 0 {
			e.again = time.Duration(1 + r.Int64N(int64(15*time.Second)))
		}
		out = append(out, e)
	}
	return out
}

// report delivers an event until the API has taken it.
func (u *users) report(e event) {
	pause := e.at - u.w.since()
	for i := range 2 {
		if u.w.pause(context.Background(), u.p, pause) != nil {
			return
		}
		body := map[string]any{"n": strconv.Itoa(e.n)}
		b, _ := json.Marshal(body)
		h, err := webhook.Sign(webhook.GitHub, hookSecret, fmt.Sprintf("delivery-%d", e.n), "push", b, time.Now())
		if err != nil {
			panic(err)
		}
		if code, m := u.askWith("POST", "/hooks/default/hook", body, h); code >= 300 {
			u.complain("event %d was refused: %d %v", e.n, code, m)
		}
		u.w.say("users", "event %d reported (%d)", e.n, i+1)
		if pause = e.again; pause == 0 {
			return
		}
	}
}

// between returns a random duration in [a, b).
func between(r *rand.Rand, a, b time.Duration) time.Duration {
	return a + time.Duration(r.Int64N(int64(b-a)))
}
