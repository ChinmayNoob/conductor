package sim

import (
	"database/sql/driver"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Report is what became of a run.
type Report struct {
	Seed       uint64
	Shape      string
	Plan       Plan
	Violations []Violation
	Digest     string // the same for the same run
	Lasted     time.Duration
	Real       time.Duration
	Events     int
	Tasks      int
	Runs       int
	Attempts   int
	Programs   int // that ran in a sandbox and count
	Calls      int // of functions that are steps of code
	Late       int // what a process still said about a turn it had lost
	Leaders    int
	Conns      int      // real connections to Postgres
	Story      []string `json:",omitempty"`
}

// Violation is a promise that a run broke.
type Violation struct {
	Rule    string
	Subject string // the task or run it is about
	Message string
}

func (v Violation) String() string { return fmt.Sprintf("%s: %s: %s", v.Rule, v.Subject, v.Message) }

// How long the cluster may take, once the storm is over, to finish everything
// it accepted. The slowest road is a retry with exponential backoff of a task
// that times out each time.
const patience = 12 * time.Minute

// run plays a world's story from beginning to end. It returns once every
// goroutine it started is on its way out.
func (w *World) run() *Report {
	s := makeShape(w.seed)
	defs := makeDefinitions(w.seed)
	quiet := stormEnds
	wishes := append(makeWishes(w.seed, quiet-20*time.Second), makeCodeWishes(w.seed, quiet-20*time.Second)...)
	fns := makeFunctions(w.seed)

	for i := range s.coordinators {
		w.addNode(fmt.Sprintf("coord-%d", i+1), fmt.Sprintf("10.0.1.%d:50051", i+1), bootCoordinator)
	}
	var apis []*node
	for i := range s.apis {
		apis = append(apis, w.addNode(fmt.Sprintf("api-%d", i+1), fmt.Sprintf("10.0.2.%d:8081", i+1), bootAPI))
	}
	for i, slots := range s.slots {
		w.addNode(fmt.Sprintf("worker-%d", i+1), fmt.Sprintf("10.0.3.%d:50052", i+1), bootWorker(slots))
	}
	for i := range s.code {
		w.addNode(fmt.Sprintf("code-%d", i+1), fmt.Sprintf("10.0.4.%d:0", i+1), bootCode(3, apis, fns))
	}
	components := w.order
	for i, n := range components {
		<-w.alarm(between(chance(w.seed, "boot", i), time.Millisecond, 700*time.Millisecond)).C
		w.up(n)
	}

	people := w.addNode("users", "10.0.9.1:0", func(*process) {})
	w.up(people)
	u := &users{w: w, p: people.proc, apis: apis}
	u.prepare(w.seed, defs, fns)
	for _, x := range wishes {
		u.wait.Go(func() { u.grant(x, defs) })
	}
	events := makeEvents(w.seed, quiet-20*time.Second)
	for _, e := range events {
		u.wait.Go(func() { u.report(e) })
	}
	for _, f := range w.plan.Faults {
		go func() {
			<-w.alarm(f.At - w.since()).C
			w.strike(f)
		}()
	}

	<-w.alarm(quiet + time.Second - w.since()).C
	for _, n := range components {
		w.up(n) // all of them should be, but a slow shutdown may end late
	}
	w.say("STORM", "is over")
	u.ask("POST", "/v1/schedules/tick/pause", nil)

	late := !w.settle(u, wishes, len(events))
	var extra []Violation
	if !late {
		// Reports that are still on their way get time to do harm.
		<-w.alarm(45 * time.Second).C
		extra = w.probe(u, s.totalSlots())
	}
	lasted := w.since()

	w.kill(people.proc, false)
	for _, n := range w.order {
		w.kill(n.proc, false)
	}
	u.wait.Wait()

	r := &Report{Seed: w.seed, Shape: s.String(), Plan: w.plan, Lasted: lasted}
	r.Violations = append(w.check(u, wishes, events, defs, fns, late), extra...)
	w.trace.mu.Lock()
	r.Events = len(w.trace.lines)
	w.trace.mu.Unlock()
	r.Digest = w.trace.digest()
	r.Attempts, r.Calls = len(w.runs), len(w.calls)
	r.Late = w.late
	r.Tasks = w.count(`SELECT count(*) FROM tasks`)
	r.Runs = w.count(`SELECT count(*) FROM workflows`)
	r.Programs = w.count(`SELECT count(*) FROM sandbox_runs`)
	r.Leaders = w.count(`SELECT epoch FROM coordinator_leader`)
	return r
}

// prepare stores what the users' work needs.
func (u *users) prepare(seed uint64, defs []definition, fns []function) {
	for _, f := range fns { // the processes with the code do it too, but later
		if code, m := u.ask("PUT", "/v1/workflow-definitions", f.definition()); code >= 300 {
			panic(fmt.Sprintf("sim: function refused: %d %v", code, m))
		}
	}
	for _, d := range defs {
		if code, m := u.ask("PUT", "/v1/workflow-definitions", d.body(seed)); code >= 300 {
			panic(fmt.Sprintf("sim: definition refused: %d %v", code, m))
		}
	}
	hooked := map[string]any{"name": "hooked", "inputs": map[string]any{"n": map[string]any{"required": true}}, "steps": []any{
		map[string]any{"name": "react", "run": job{Do: "react", Ms: 700}.command()},
	}}
	if code, m := u.ask("PUT", "/v1/workflow-definitions", hooked); code >= 300 {
		panic(fmt.Sprintf("sim: definition refused: %d %v", code, m))
	}
	if code, m := u.ask("POST", "/v1/webhooks", map[string]any{
		"name": "hook", "provider": "github", "secret": hookSecret, "workflow": "hooked", "input": map[string]any{"n": "${{ event.n }}"},
	}); code >= 300 && code != 409 {
		panic(fmt.Sprintf("sim: webhook refused: %d %v", code, m))
	}
	if code, m := u.ask("PUT", "/v1/queues/narrow", map[string]any{"concurrency_limit": narrowLimit}); code >= 300 {
		panic(fmt.Sprintf("sim: queue refused: %d %v", code, m))
	}
	if code, m := u.ask("PUT", "/v1/schedules/tick", map[string]any{
		"cron": "* * * * *", "misfire_policy": "catch_up",
		"task": map[string]any{"command": job{Do: "tick", Ms: 500}.command(), "max_retries": 5},
	}); code >= 300 {
		panic(fmt.Sprintf("sim: schedule refused: %d %v", code, m))
	}
}

// settle waits until everything that was accepted has ended.
func (w *World) settle(u *users, wishes []*wish, events int) bool {
	for began := w.since(); w.since()-began < patience; {
		<-w.alarm(3 * time.Second).C
		u.mu.Lock()
		waiting := 0
		for _, x := range wishes {
			if x.id == "" && !x.moot {
				waiting++
			}
		}
		waiting -= len(u.refused)
		u.mu.Unlock()
		if waiting <= 0 && w.count(`SELECT count(*) FROM workflows WHERE type = 'hooked'`) >= events && w.count(`SELECT count(*) FROM tasks WHERE status IN ('QUEUED', 'STARTED')`) == 0 &&
			w.count(`SELECT count(*) FROM workflows WHERE status IN ('RUNNING', 'COMPENSATING')`) == 0 {
			w.say("users", "everything has ended")
			return true
		}
	}
	return false
}

// promptly is how soon a task runs that nothing holds up.
const promptly = time.Second

// probe checks that the cluster is as good as new: as many tasks as there are
// slots all run at once, and right away. If the leader lost count of its
// workers' slots, they don't.
func (w *World) probe(u *users, slots int) []Violation {
	asked := make(map[string]time.Duration)
	for i := range slots {
		_, m := u.ask("POST", "/v1/tasks", map[string]any{
			"command": job{Do: "probe", Ms: 20000}.command(), "idempotency_key": fmt.Sprintf("probe-%d", i),
		})
		id, _ := m["id"].(string)
		asked[id] = w.since()
	}
	<-w.alarm(15 * time.Second).C
	w.mu.Lock()
	running, slowest := 0, time.Duration(0)
	for _, x := range w.runs {
		if at, ok := asked[x.task]; ok && x.end == 0 {
			running++
			slowest = max(slowest, x.start-at)
		}
	}
	w.mu.Unlock()
	<-w.alarm(30 * time.Second).C
	if running != slots {
		return []Violation{{"capacity", "cluster", fmt.Sprintf("after the storm only %d of %d slots are used", running, slots)}}
	}
	if slowest > promptly {
		return []Violation{{"prompt", "cluster", fmt.Sprintf("a task waited %v, with nothing else to do", slowest.Round(time.Millisecond))}}
	}
	return nil
}

// query reads the database directly, as text.
func (w *World) query(q string, args ...any) [][]string {
	w.pg.mu.Lock()
	rows := w.pg.direct(q, args...)
	w.pg.mu.Unlock()
	out := make([][]string, len(rows))
	for i, row := range rows {
		out[i] = make([]string, len(row))
		for j, v := range row {
			out[i][j] = text(v)
		}
	}
	return out
}

func text(v driver.Value) string {
	switch v := v.(type) {
	case nil:
		return ""
	case []byte:
		return string(v)
	}
	return fmt.Sprint(v)
}

func (w *World) count(q string) int { return number(w.query(q)[0][0]) }

// number reads a number the database returned.
func number(s string) int {
	n, err := strconv.Atoi(s)
	if err != nil {
		panic(fmt.Sprintf("sim: not a number: %q", s))
	}
	return n
}

// story returns the trace without its details, or all of it.
func (w *World) story(all bool) []string {
	var out []string
	for _, l := range w.trace.sorted() {
		text := l.String()
		if all { // to the nanosecond, as in the digest
			text = fmt.Sprintf("%d  %s", l.at, text)
		}
		if all || !l.minor {
			out = append(out, strings.TrimRight(text, "\n"))
		}
	}
	return out
}
