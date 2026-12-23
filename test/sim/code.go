package sim

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// This file is a program with workflows as code: it asks the API for turns and
// carries them out, as the Python SDK does, which can't be in here. The
// protocol and everything behind it are the real ones.
//
// Its functions are made up from the seed. What they do next depends on what
// their steps came to, so a wrong result leads them astray.

const codeApp = "app"

// function is a workflow that is code: the moves it makes, one after another.
type function struct {
	name  string
	moves []move
	fails bool // raises an error when it is through
}

type move struct {
	kind    string // run, sleep, approval, signal or task
	name    string
	twin    bool // two steps at once
	each    bool // as many steps, one by one, as the last value says
	job     job  // what a run does; its Fail is for each attempt
	undo    bool
	retries int
	delay   time.Duration // before it is tried again
	caught  bool          // the function goes on when it fails
	seconds float64       // sleep, or the longest wait
}

func makeFunctions(seed uint64) []function {
	r := chance(seed, "functions")
	var out []function
	for i := range 2 {
		f := function{name: fmt.Sprintf("fn-%d", i+1), fails: r.IntN(4) == 0}
		for j := range 3 + r.IntN(5) {
			m := move{kind: "run", name: fmt.Sprintf("m%d", j+1), undo: r.IntN(2) == 0, caught: r.IntN(2) == 0,
				job:     job{Do: "call", Ms: 50 + r.IntN(4000), Fail: []int{0, 0, 20, 40}[r.IntN(4)]},
				retries: r.IntN(5), delay: []time.Duration{300 * time.Millisecond, time.Second, 14 * time.Second}[r.IntN(3)]}
			if j > 0 { // the first is one that every run gets to
				switch r.IntN(9) {
				case 0, 1:
					m.twin = true
				case 2:
					m.each = true
				case 3:
					m.kind, m.seconds = "sleep", float64(1+r.IntN(25))
				case 4:
					m.kind, m.seconds = "approval", float64(2+r.IntN(15)) // nobody comes
				case 5:
					m.kind = "signal"
				case 6:
					m.kind = "task"
				}
			}
			if m.kind != "run" && m.kind != "task" {
				m.undo = false
			}
			f.moves = append(f.moves, m)
		}
		out = append(out, f)
	}
	return out
}

func (f function) definition() map[string]any {
	return map[string]any{"name": f.name, "code": map[string]any{"app": codeApp, "version": 1}}
}

// codeCall is one call of a step's function that really happened, or of the
// function that undoes it.
type codeCall struct {
	run        string
	number     int
	attempt    int
	undo       bool
	where      string
	start, end time.Duration
	value      int
	outcome    string // done, failed, or nothing if its process died
}

// --- the process ---

type codeProcess struct {
	p     *process
	apis  []*node
	slots int
	fns   []function

	mu       sync.Mutex
	held     map[string]*codeTurn
	draining bool
	working  sync.WaitGroup
}

func bootCode(slots int, apis []*node, fns []function) func(p *process) {
	return func(p *process) {
		c := &codeProcess{p: p, apis: apis, slots: slots, fns: fns, held: make(map[string]*codeTurn)}
		go func() {
			for _, f := range fns {
				if _, _, err := c.send("PUT", "/v1/workflow-definitions", f.definition()); err != nil {
					return
				}
			}
			for c.poll(10) == nil {
			}
		}()
		p.stop = func() {
			c.mu.Lock()
			c.draining = true
			c.mu.Unlock()
			_ = c.poll(0)
			done := make(chan struct{})
			go func() { c.working.Wait(); close(done) }()
			patience := p.w.alarm(25 * time.Second)
			defer patience.Stop()
			select {
			case <-done:
			case <-patience.C:
			case <-p.dead:
			}
		}
	}
}

func (c *codeProcess) isDraining() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.draining
}

// poll says which turns the process has and takes new ones. It only returns
// an error once the process is dead.
func (c *codeProcess) poll(wait float64) error {
	c.mu.Lock()
	held := []any{}
	for _, id := range sortedTasks(c.held) {
		held = append(held, map[string]any{"id": id, "lease": c.held[id].Lease})
	}
	draining := c.draining
	c.mu.Unlock()
	serves := []any{}
	for _, f := range c.fns {
		serves = append(serves, map[string]any{"name": f.name, "version": 1})
	}
	body := map[string]any{"app": codeApp, "instance": strings.ReplaceAll(c.p.name, "#", "."), "slots": c.slots,
		"workflows": serves, "held": held, "wait_seconds": wait, "draining": draining}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	w := c.p.w
	code, b, err := w.request(ctx, c.p, c.api(0), "POST", "/v1/code/poll", body, nil)
	if err != nil || code != http.StatusOK {
		return w.pause(context.Background(), c.p, 500*time.Millisecond)
	}
	var answer struct{ Turns []*codeTurn }
	if err := json.Unmarshal(b, &answer); err != nil {
		panic(err)
	}
	for _, t := range answer.Turns {
		t.c = c
		c.mu.Lock()
		c.held[t.ID] = t
		c.mu.Unlock()
		c.working.Go(func() {
			t.carryOut()
			c.mu.Lock()
			delete(c.held, t.ID)
			c.mu.Unlock()
		})
	}
	if c.p.isDead() {
		return errDead
	}
	return nil
}

// api picks a server; another one each time it is asked again.
func (c *codeProcess) api(try int) *node {
	return c.apis[(try+c.p.node.incarnation)%len(c.apis)]
}

// send repeats a request until it is answered.
func (c *codeProcess) send(method, path string, body any) (int, []byte, error) {
	backoff := 50 * time.Millisecond
	for try := 0; ; try++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		code, b, err := c.p.w.request(ctx, c.p, c.api(try), method, path, body, nil)
		cancel()
		if err == nil && code < 500 && code != http.StatusTooManyRequests {
			return code, b, nil
		}
		if err := c.p.w.pause(context.Background(), c.p, backoff); err != nil {
			return 0, nil, err
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

// --- a turn ---

// What ends a function's turn before the function does.
var (
	errLost      = errors.New("the turn isn't this process's any more")
	errCancelled = errors.New("the run was cancelled")
	errReleased  = errors.New("the process is about to stop")
	errUnwound   = errors.New("this is as far as the function had got")
	errDiverged  = errors.New("the journal has another step here")
	errHole      = errors.New("the journal doesn't have this step")
)

// errStep is the failure of a step, which the function may catch.
type errStep struct{ name string }

func (e errStep) Error() string { return "step " + e.name + " failed" }

// suspended: the function has to wait for steps.
type suspended struct {
	waiting []int
	wake    time.Duration // 0 is only when they have ended
}

func (suspended) Error() string { return "the function waits" }

type codeStep struct {
	Number         int
	Kind, Name     string
	Status         string
	Result         json.RawMessage
	Attempt        int
	Failures       int
	RetryInSeconds float64 `json:"retry_in_seconds"`
	HasUndo        bool    `json:"has_undo"`
	Inherited      bool
}

type codeTurn struct {
	ID         string
	Lease      int
	WorkflowID string `json:"workflow_id"`
	Workflow   string
	Status     string
	Steps      []*codeStep

	c       *codeProcess // nil to only read the journal
	next    int
	undoing bool
	undos   []undoOf
}

type undoOf struct {
	number int
	move   move
}

// carryOut calls the function and ends the turn with what came of it.
func (t *codeTurn) carryOut() {
	i := slices.IndexFunc(t.c.fns, func(f function) bool { return f.name == t.Workflow })
	f := t.c.fns[i]
	t.undoing = t.Status != "RUNNING"
	values, err := t.call(f)
	var wait suspended
	switch {
	case errors.Is(err, errLost), errors.Is(err, errDead):
		return
	case errors.Is(err, errDiverged):
		t.end("diverged", map[string]any{"error": err.Error()})
	case t.undoing:
		if t.undoAll() == nil {
			t.end("undone", nil)
		}
	case errors.Is(err, errReleased):
		t.end("released", nil)
	case errors.As(err, &wait):
		t.end("waiting", map[string]any{"waiting": wait.waiting, "wake_seconds": wait.wake.Seconds()})
	case err != nil:
		t.end("failed", map[string]any{"error": err.Error()})
	default:
		if t.end("completed", map[string]any{"result": values}) {
			t.end("failed", map[string]any{"error": "cancelled"})
		}
	}
}

// end reports whether the run was cancelled meanwhile.
func (t *codeTurn) end(outcome string, more map[string]any) bool {
	body := map[string]any{"outcome": outcome}
	for k, v := range more {
		body[k] = v
	}
	b, err := t.say("/end", body)
	return err == nil && bytes.Contains(b, []byte(`"cancelled":true`))
}

// say sends something about the turn, which counts only while it is ours.
func (t *codeTurn) say(path string, body map[string]any) ([]byte, error) {
	body["lease"] = t.Lease
	code, b, err := t.c.send("POST", "/v1/code/turns/"+t.ID+path, body)
	switch {
	case err != nil:
		return nil, err
	case code == http.StatusConflict:
		t.c.p.w.change(func() { t.c.p.w.late++ })
		return nil, errLost
	case code >= 300:
		t.c.p.w.say(t.c.p.node.name, "REFUSED %s: %d %s", path, code, b)
		return nil, errLost
	}
	return b, nil
}

// call is the function. It returns the values of its steps.
func (t *codeTurn) call(f function) ([]int, error) {
	values := []int{}
	for _, m := range f.moves {
		times := 1
		if m.each && len(values) > 0 {
			times = 1 + max(values[len(values)-1], 0)%4
		}
		for range times {
			got, err := t.make(m)
			if failed := (errStep{}); errors.As(err, &failed) && m.caught {
				got, err = []int{-1}, nil
			}
			if err != nil {
				return nil, err
			}
			values = append(values, got...)
		}
	}
	if f.fails {
		return nil, errors.New("it wasn't meant to be")
	}
	return values, nil
}

// make does one step, or two at once, and waits until they have ended.
func (t *codeTurn) make(m move) ([]int, error) {
	n := 1
	if m.twin {
		n = 2
	}
	steps := make([]*codeStep, n)
	for i := range steps {
		number := t.next
		t.next++
		if number < len(t.Steps) {
			steps[i] = t.Steps[number]
		}
		if s := steps[i]; s != nil {
			if s.Kind != m.kind || s.Name != stepName(m, number) {
				return nil, errDiverged
			}
			if m.undo && !s.Inherited && (s.Status == "COMPLETED" || s.Status == "COMPENSATING") {
				t.undos = append(t.undos, undoOf{number, m})
			}
		}
	}
	first := t.next - n
	values, errs := make([]int, n), make([]error, n)
	var both sync.WaitGroup
	for i, s := range steps {
		if n == 1 {
			values[i], errs[i] = t.one(m, first+i, s)
			break
		}
		both.Go(func() { values[i], errs[i] = t.one(m, first+i, s) })
	}
	both.Wait()
	// Leaving comes before failing, and all that is waited for counts.
	var wait suspended
	for _, err := range errs {
		var one suspended
		if errors.As(err, &one) {
			wait.waiting = append(wait.waiting, one.waiting...)
			if one.wake > 0 && (wait.wake == 0 || one.wake < wait.wake) {
				wait.wake = one.wake
			}
		} else if failed := (errStep{}); err != nil && !errors.As(err, &failed) {
			return nil, err
		}
	}
	if wait.waiting != nil {
		return nil, wait
	}
	return values, errors.Join(errs...)
}

func stepName(m move, number int) string { return m.name + "." + strconv.Itoa(number) }

func (t *codeTurn) one(m move, number int, s *codeStep) (int, error) {
	if s != nil {
		switch {
		case s.Status == "COMPLETED", strings.HasPrefix(s.Status, "COMPENSAT"):
			return valueOf(m.kind, s.Result), nil
		case s.Status == "FAILED" && (m.kind == "approval" || m.kind == "signal"):
			return 0, nil // the answer was no
		case s.Status == "FAILED":
			return 0, errStep{s.Name}
		}
	}
	switch {
	case t.undoing:
		return 0, errUnwound
	case t.c == nil:
		return 0, errHole
	case m.kind == "run":
		return t.perform(m, number, s)
	}
	if s == nil {
		body := map[string]any{"seconds": m.seconds}
		switch m.kind {
		case "approval":
			body["message"] = "fine?"
		case "signal":
			body["signal"] = "go"
		case "task":
			body["task"] = map[string]any{"command": m.job.command(), "max_retries": m.retries, "retry_delay_seconds": 1, "timeout_seconds": 40}
		}
		if m.kind == "sleep" {
			t.c.p.w.sleeps(t.WorkflowID, number)
		}
		if err := t.start(m, number, body); err != nil {
			return 0, err
		}
	}
	return 0, suspended{waiting: []int{number}}
}

// valueOf is what the function makes of a step's result.
func valueOf(kind string, result json.RawMessage) int {
	if kind == "run" {
		n, err := strconv.Atoi(string(result))
		if err != nil {
			return -2
		}
		return n
	}
	var plain bytes.Buffer
	_ = json.Compact(&plain, result)
	h := fnv.New32a()
	h.Write(plain.Bytes())
	return int(h.Sum32() % 1000)
}

// start writes down that a step begins, and finds out whether it may.
func (t *codeTurn) start(m move, number int, more map[string]any) error {
	body := map[string]any{"number": number, "kind": m.kind, "name": stepName(m, number), "call": m.name + "()", "has_undo": m.undo}
	for k, v := range more {
		body[k] = v
	}
	if t.c.isDraining() {
		return errReleased
	}
	b, err := t.say("/steps", body)
	if err != nil {
		return err
	}
	var answer struct {
		Cancelled bool
		Conflict  string
	}
	if err := json.Unmarshal(b, &answer); err != nil {
		panic(err)
	}
	switch {
	case answer.Cancelled:
		return errCancelled
	case answer.Conflict != "":
		return errDiverged
	}
	return nil
}

// patienceHere is how long a process waits to try a step again. For longer,
// it lets the run go.
const patienceHere = 10 * time.Second

// perform calls a step's function until it is done or has failed for good.
func (t *codeTurn) perform(m move, number int, s *codeStep) (int, error) {
	w, p := t.c.p.w, t.c.p
	attempt, failures, wait := 0, 0, time.Duration(0)
	if s != nil {
		attempt, failures, wait = s.Attempt, s.Failures, time.Duration(s.RetryInSeconds*float64(time.Second))
	}
	path := "/steps/" + strconv.Itoa(number)
	for {
		if wait > patienceHere {
			return 0, suspended{waiting: []int{number}, wake: wait}
		}
		if wait > 0 {
			if err := w.pause(context.Background(), p, wait); err != nil {
				return 0, err
			}
		}
		attempt++
		if err := t.start(m, number, map[string]any{"attempt": attempt}); err != nil {
			return 0, err
		}
		value, ok, err := t.work(m, number, attempt, false)
		if err != nil {
			return 0, err
		}
		if ok {
			_, err := t.say(path, map[string]any{"status": "COMPLETED", "result": value, "failures": failures})
			return value, err
		}
		if failures++; failures > m.retries {
			if _, err := t.say(path, map[string]any{"status": "FAILED", "error": "bad luck", "failures": failures}); err != nil {
				return 0, err
			}
			return 0, errStep{stepName(m, number)}
		}
		wait = m.delay
		if _, err := t.say(path, map[string]any{"status": "RUNNING", "error": "bad luck", "failures": failures, "retry_in_seconds": wait.Seconds()}); err != nil {
			return 0, err
		}
	}
}

// work is a call of a step's function, or of what undoes it. The value says
// which attempt it is from.
func (t *codeTurn) work(m move, number, attempt int, undo bool) (value int, ok bool, err error) {
	w, p := t.c.p.w, t.c.p
	r := chance(w.seed, "call", t.WorkflowID, number, attempt, undo)
	x := &codeCall{run: t.WorkflowID, number: number, attempt: attempt, undo: undo, where: p.name, start: w.since(), value: r.IntN(1000)}
	w.mu.Lock()
	w.calls = append(w.calls, x)
	w.mu.Unlock()
	fails := r.IntN(100) < m.job.Fail
	if err := w.pause(context.Background(), p, time.Duration(1+r.IntN(m.job.Ms))*time.Millisecond); err != nil {
		return 0, false, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	x.end, x.outcome = w.since(), "done"
	if fails {
		x.outcome = "failed"
	}
	return x.value, !fails, nil
}

// undoAll undoes what the journal has, the last step first.
func (t *codeTurn) undoAll() error {
	for _, u := range slices.Backward(t.undos) {
		path := "/steps/" + strconv.Itoa(u.number)
		for failures := 0; ; {
			if t.c.isDraining() {
				t.end("released", nil)
				return errReleased
			}
			if _, err := t.say(path, map[string]any{"status": "COMPENSATING"}); err != nil {
				return err
			}
			_, ok, err := t.work(u.move, u.number, failures+1, true)
			if err != nil {
				return err
			}
			end := map[string]any{"status": "COMPENSATED"}
			if !ok {
				if failures++; failures <= 3 {
					continue
				}
				end = map[string]any{"status": "COMPENSATION_FAILED", "error": "bad luck"}
			}
			if _, err := t.say(path, end); err != nil {
				return err
			}
			break
		}
	}
	return nil
}

// sleeps notes when a run is about to be put to sleep.
func (w *World) sleeps(run string, number int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls = append(w.calls, &codeCall{run: run, number: number, start: w.since(), end: w.since(), outcome: "asleep"})
}

// --- what has to be true of them ---

// codeRow is a step of a run as the database has it at the end.
type codeRow struct {
	codeStep
	inheritedFrom string
}

// checkCode: a run's journal is what really happened, and what came of the run
// follows from its journal.
func (w *World) checkCode(broken func(rule, subject, format string, args ...any), fns []function) {
	journals := make(map[string][]*codeRow)
	for _, r := range w.query(`SELECT s.workflow_id::text, s.step_number::text, s.kind, s.name, s.status::text, COALESCE(s.result::text, ''), s.attempt::text,
		s.failures::text, s.has_undo::int::text, COALESCE(s.inherited_from::text, '') FROM workflow_steps s WHERE s.kind IS NOT NULL ORDER BY s.workflow_id, s.step_number`) {
		row := &codeRow{codeStep: codeStep{Number: number(r[1]), Kind: r[2], Name: r[3], Status: r[4], Result: json.RawMessage(r[5]),
			Attempt: number(r[6]), Failures: number(r[7]), HasUndo: r[8] == "1", Inherited: r[9] != ""}, inheritedFrom: r[9]}
		journals[r[0]] = append(journals[r[0]], row)
	}
	w.mu.Lock()
	calls := make(map[string][]*codeCall)
	for _, x := range w.calls {
		calls[x.run] = append(calls[x.run], x)
	}
	w.mu.Unlock()

	for _, r := range w.query(`SELECT w.id::text, w.type, w.status::text, COALESCE(c.result::text, ''), COALESCE(w.forked_from::text, ''), COALESCE(w.forked_at, ''), COALESCE(w.error_message, '')
		FROM workflows w JOIN code_runs c ON c.workflow_id = w.id ORDER BY w.created_at, w.id`) {
		id, status, result := r[0], r[2], r[3]
		f := fns[slices.IndexFunc(fns, func(f function) bool { return f.name == r[1] })]
		journal := journals[id]
		if r[6] == errDiverged.Error() {
			broken("journal", id, "the function didn't recognize what it had done")
		}
		w.checkJournal(broken, id, f, journal, calls[id])
		w.checkUndone(broken, id, status, journal, calls[id])
		if r[4] != "" {
			checkInherited(broken, id, r[5], journal, journals[r[4]])
		}
		if status != "COMPLETED" {
			continue
		}
		t := &codeTurn{}
		for _, row := range journal {
			t.Steps = append(t.Steps, &row.codeStep)
		}
		values, err := t.call(f)
		want, _ := json.Marshal(values)
		var got bytes.Buffer
		_ = json.Compact(&got, []byte(result))
		if err != nil || t.next != len(journal) || !bytes.Equal(want, got.Bytes()) {
			broken("replay", id, "it returned %s; its journal of %d steps gives %s after %d (%v)", got.String(), len(journal), want, t.next, err)
		}
	}
}

// checkJournal: each result is what the attempt that counts came to, and no
// function was called again once it was there.
func (w *World) checkJournal(broken func(rule, subject, format string, args ...any), id string, f function, journal []*codeRow, calls []*codeCall) {
	seen := make(map[[2]int]string)
	first := make(map[int]time.Duration)
	counts := make(map[int]*codeCall) // the one whose result was recorded
	asleep := make(map[int]time.Duration)
	for _, x := range calls {
		if x.undo {
			continue
		}
		if x.outcome == "asleep" {
			if _, ok := asleep[x.number]; !ok {
				asleep[x.number] = x.start
			}
			continue
		}
		key := [2]int{x.number, x.attempt}
		if where := seen[key]; where != "" {
			broken("attempt", id, "attempt %d of step %d was made twice, by %s and %s", x.attempt, x.number, where, x.where)
		}
		seen[key] = x.where
		if at, ok := first[x.number]; !ok || x.start < at {
			first[x.number] = x.start
		}
		if x.number >= len(journal) {
			broken("journal", id, "%s did step %d, which isn't in the journal", x.where, x.number)
			continue
		}
		row := journal[x.number]
		if row.Inherited {
			broken("fork", id, "step %d was taken over, and yet done again by %s", x.number, x.where)
		}
		if x.attempt > row.Attempt {
			broken("journal", id, "step %d was called a %dth time, the journal has %d", x.number, x.attempt, row.Attempt)
		}
		if x.attempt == row.Attempt && x.outcome == "done" {
			counts[x.number] = x
		}
		if len(w.plan.Faults) == 0 && x.outcome == "" && x.end == 0 {
			broken("once", id, "attempt %d of step %d was cut off on a calm day", x.attempt, x.number)
		}
	}
	for i, row := range journal {
		if row.Number != i {
			broken("journal", id, "step %d is in place %d", row.Number, i)
		}
		if row.Kind != "run" || row.Inherited || row.Status == "FAILED" || row.Status == "CANCELLED" {
			continue
		}
		x := counts[i]
		if x == nil {
			broken("result", id, "step %d is %s by attempt %d, which never finished", i, row.Status, row.Attempt)
			continue
		}
		if strconv.Itoa(x.value) != string(row.Result) {
			broken("result", id, "attempt %d of step %d came to %d, the journal has %s", x.attempt, i, x.value, row.Result)
		}
		base, _, _ := strings.Cut(row.Name, ".")
		for later, start := range first {
			if later <= i || later >= len(journal) || start >= x.end {
				continue
			}
			if other, _, _ := strings.Cut(journal[later].Name, "."); other != base { // or it may be its twin
				broken("order", id, "step %d began at %s, before step %d was done", later, clock(start), i)
			}
		}
	}
	for i, m := range f.moves {
		if m.kind != "sleep" {
			continue
		}
		for n, row := range journal {
			since, ok := asleep[n]
			if !ok || !strings.HasPrefix(row.Name, m.name+".") {
				continue
			}
			for later, start := range first {
				if want := time.Duration(m.seconds * float64(time.Second)); later > n && start-since < want {
					broken("sleep", id, "step %d began %v after move %d put the run to sleep for %v", later, start-since, i, want)
				}
			}
		}
	}
}

// checkUndone: a run that didn't work out has undone what it could, the last
// step first.
func (w *World) checkUndone(broken func(rule, subject, format string, args ...any), id, status string, journal []*codeRow, calls []*codeCall) {
	began, done := make(map[int]time.Duration), make(map[int]time.Duration)
	for _, x := range calls {
		if !x.undo {
			continue
		}
		if at, ok := began[x.number]; !ok || x.start < at {
			began[x.number] = x.start
		}
		if at, ok := done[x.number]; x.outcome == "done" && (!ok || x.end < at) {
			done[x.number] = x.end
		}
	}
	over := status == "FAILED" || status == "CANCELLED"
	if !over && len(began) > 0 {
		broken("saga", id, "the run is %s, but steps of it were undone", status)
	}
	last := -1 // the undone step after this one
	for i, row := range slices.Backward(journal) {
		switch row.Status {
		case "PENDING", "RUNNING", "COMPENSATING":
			if over || status == "COMPLETED" {
				broken("saga", id, "the run is %s, but step %d is still %s", status, i, row.Status)
			}
		case "COMPLETED":
			if over && row.HasUndo && !row.Inherited {
				broken("saga", id, "the run is %s, but step %d was never undone", status, i)
			}
		case "COMPENSATED":
			if _, ok := done[i]; !ok {
				broken("saga", id, "step %d counts as undone, but nothing undid it", i)
				continue
			}
			if last >= 0 && began[i] < done[last] {
				broken("order", id, "step %d began to be undone at %s, before step %d was at %s", i, clock(began[i]), last, clock(done[last]))
			}
			last = i
		}
	}
}

// checkInherited: a fork has the beginning of its original's journal, as far
// as that still stood, and nothing from behind the step it starts from.
func checkInherited(broken func(rule, subject, format string, args ...any), id, at string, journal, original []*codeRow) {
	from := slices.IndexFunc(original, func(r *codeRow) bool { return r.Name == at })
	stands := 0
	for stands < from && slices.Contains([]string{"COMPLETED", "FAILED"}, original[stands].Status) {
		stands++
	}
	n := 0
	for n < len(journal) && journal[n].Inherited {
		n++
	}
	if n != stands {
		broken("fork", id, "forked at step %d of a run of which %d stood, but took over %d", from, stands, n)
	}
	for i, row := range journal {
		if i >= n && row.Inherited {
			broken("fork", id, "step %d was taken over, but not step %d", i, n)
		}
		if i < min(n, len(original)) && !bytes.Equal(row.Result, original[i].Result) {
			broken("fork", id, "step %d came to %s, but the fork has %s", i, original[i].Result, row.Result)
		}
	}
}

// makeCodeWishes is what the users want of the functions.
func makeCodeWishes(seed uint64, until time.Duration) []*wish {
	r := chance(seed, "code wishes")
	var out []*wish
	for i := range 3 + r.IntN(6) {
		x := &wish{at: between(r, 2*time.Second, until).Round(time.Microsecond), method: "POST", path: "/v1/workflows", key: fmt.Sprintf("code-%d", i),
			body: map[string]any{"workflow": fmt.Sprintf("fn-%d", 1+r.IntN(2))}, code: true, signalAfter: between(r, 1, 40*time.Second)}
		if r.IntN(5) == 0 {
			x.cancelAfter = between(r, 1, 40*time.Second)
		}
		out = append(out, x)
		if r.IntN(3) == 0 {
			out = append(out, &wish{at: x.at, method: "POST", key: "fork-of-" + x.key, forks: x, code: true, forkStep: r.IntN(12), signalAfter: between(r, 1, 20*time.Second)})
		}
	}
	slices.SortStableFunc(out, func(a, b *wish) int { return cmp.Compare(a.at, b.at) })
	return out
}

// busyWithCode waits for a process to call a function of a step, and returns
// the machine it is on, or "" if none does for so long.
func (w *World) busyWithCode(patience time.Duration) string {
	for end := w.since() + patience; w.since() < end; <-w.alarm(20 * time.Millisecond).C {
		w.mu.Lock()
		calls := slices.Clone(w.calls)
		w.mu.Unlock()
		for _, n := range w.order {
			if p := n.proc; p != nil && !p.isDead() && slices.ContainsFunc(calls, func(x *codeCall) bool { return x.where == p.name && x.outcome == "" }) {
				return n.name
			}
		}
	}
	return ""
}
