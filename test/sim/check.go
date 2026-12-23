package sim

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/workflow"
)

// check compares what the database says at the end with what the users were
// told and what the workers really did. Rules that hold at every moment are
// triggers in the database (see simChecks); what they found is included.
func (w *World) check(u *users, wishes []*wish, events []event, defs []definition, fns []function, late bool) []Violation {
	var out []Violation
	broken := func(rule, subject, format string, args ...any) {
		out = append(out, Violation{rule, subject, fmt.Sprintf(format, args...)})
	}

	for _, row := range w.query(`SELECT subject, message, to_char(at - $1::timestamptz, 'MI:SS.MS') FROM sim.violations ORDER BY id LIMIT 20`, epochStart) {
		broken("transition", row[0], "%s (at %s)", row[1], row[2])
	}
	for _, r := range u.refused {
		broken("refused", "users", "%s", r)
	}

	type task struct {
		id, kind, status, output, key, run string
		attempt, retries, maxRetries       int
	}
	tasks := make(map[string]*task)
	byKey := make(map[string]*task)
	for _, row := range w.query(`SELECT id::text, status::text, COALESCE(output, ''), COALESCE(idempotency_key, ''), COALESCE(workflow_id::text, ''),
		attempt, retry_count, max_retries, type FROM tasks ORDER BY created_at, id`) {
		t := &task{id: row[0], status: row[1], output: row[2], key: row[3], run: row[4], kind: row[8]}
		t.attempt = number(row[5])
		t.retries = number(row[6])
		t.maxRetries = number(row[7])
		tasks[t.id], byKey[t.key] = t, t
		if late && (t.status == "QUEUED" || t.status == "STARTED") {
			broken("stuck", t.id, "still %s (attempt %d) %v after the storm", t.status, t.attempt, patience)
		}
	}
	runStatus := make(map[string]string)
	for _, row := range w.query(`SELECT id::text, status::text FROM workflows ORDER BY created_at, id`) {
		runStatus[row[0]] = row[1]
		if late && (row[1] == "RUNNING" || row[1] == "COMPENSATING") {
			broken("stuck", row[0], "still %s %v after the storm", row[1], patience)
		}
	}

	// What users were told holds.
	for _, x := range wishes {
		isRun := x.isRun()
		switch {
		case x.id == "":
			if late && !x.moot {
				broken("stuck", x.key, "never accepted")
			}
		case isRun && runStatus[x.id] == "":
			broken("lost", x.id, "the API accepted %s, but there is no such run", x.key)
		case !isRun && tasks[x.id] == nil:
			broken("lost", x.id, "the API accepted %s, but there is no such task", x.key)
		case !isRun && x.cancelled && tasks[x.id].status != "CANCELLED":
			broken("cancel", x.id, "the API said %s was cancelled, but it is %s", x.key, tasks[x.id].status)
		}
	}

	// Nothing is there that nobody asked for: asking again, because the answer
	// got lost, must not count twice.
	wanted := make(map[string]bool)
	for _, x := range wishes {
		wanted[x.id] = true
	}
	for _, id := range sortedTasks(tasks) {
		t := tasks[id]
		if t.run == "" && !wanted[id] && !strings.HasPrefix(t.key, "schedule:") && !strings.HasPrefix(t.key, "probe-") {
			broken("twice", id, "nobody was told of this task")
		}
	}
	for _, row := range w.query(`SELECT id::text FROM workflows WHERE type <> 'hooked' ORDER BY id`) {
		if !wanted[row[0]] {
			broken("twice", row[0], "nobody was told of this run")
		}
	}

	// What the database says about a task is what happened to it.
	w.mu.Lock()
	runs := slices.Clone(w.runs)
	w.mu.Unlock()
	byTask := make(map[string][]*execution)
	for _, x := range runs {
		for _, o := range byTask[x.task] {
			if o.attempt == x.attempt {
				broken("attempt", x.task, "attempt %d ran twice, on %s and %s", x.attempt, o.where, x.where)
			}
			// While the network is down a task may run again before its worker
			// can be told to stop. Not when all is well.
			settled := w.plan.Until + 90*time.Second
			if x.start > settled && o.end == 0 || o.end > x.start && x.start > settled {
				broken("overlap", x.task, "attempts %d and %d ran at the same time", o.attempt, x.attempt)
			}
		}
		byTask[x.task] = append(byTask[x.task], x)
	}
	done := func(id string) *execution { // the attempt whose result counts
		for _, x := range byTask[id] {
			if x.outcome == "done" && tasks[id] != nil && x.attempt == tasks[id].attempt {
				return x
			}
		}
		return nil
	}
	ranProgram := w.checkPrograms(broken)
	for _, t := range sortedTasks(tasks) {
		if tasks[t].kind == workflow.TypeCode {
			continue // a turn: see checkCode
		}
		switch t := tasks[t]; t.status {
		case "COMPLETED":
			if x := done(t.id); x == nil {
				broken("result", t.id, "completed by attempt %d, which never finished its work", t.attempt)
			} else if x.output != t.output {
				broken("result", t.id, "its output is %q, the worker said %q", t.output, x.output)
			}
		case "FAILED":
			if t.retries != t.maxRetries && !ranProgram[t.id] {
				broken("retries", t.id, "failed for good after %d of %d retries", t.retries, t.maxRetries)
			}
		}
		if len(w.plan.Faults) == 0 {
			again := 0
			for _, x := range byTask[t] {
				if x.outcome == "done" {
					again++
				}
			}
			if again > 1 {
				broken("once", t, "did its work %d times on a calm day", again)
			}
		}
	}

	started := make(map[string]int)
	for _, row := range w.query(`SELECT COALESCE(context, '{}')->>'n' FROM workflows WHERE type = 'hooked'`) {
		started[row[0]]++
	}
	for _, e := range events {
		if n := started[fmt.Sprint(e.n)]; n != 1 {
			broken("event", fmt.Sprintf("delivery-%d", e.n), "started %d runs", n)
		}
	}

	w.checkBusy(broken)
	w.checkSchedule(broken)
	w.checkSagas(broken, defs, runStatus, func(id string) []*execution { return byTask[id] })
	w.checkForks(broken, defs)
	w.checkCode(broken, fns)
	w.checkHistory(broken)
	return out
}

func sortedTasks[T any](m map[string]T) []string {
	ids := make([]string, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// checkBusy: nobody asks the database the same thing over and over.
func (w *World) checkBusy(broken func(rule, subject, format string, args ...any)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	var worst question
	for q, n := range w.asked {
		if n <= tooOften(q.text) {
			continue
		}
		if m := w.asked[worst]; n > m || n == m && (q.second < worst.second || q.second == worst.second && q.node+q.text < worst.node+worst.text) {
			worst = q
		}
	}
	if n := w.asked[worst]; n > 0 {
		broken("busy", worst.node, "asked %d times within a second: %s (at %s)", n, worst.text, clock(time.Duration(worst.second)*time.Second))
	}
}

// tooOften is more often than any node has a reason to repeat a question
// within a second. Every write of a leader begins with its fence, so that one
// comes once for each of the different things it catches up with after an
// outage: some 40 times have been seen. A loop asks 100 times and more.
func tooOften(text string) int {
	if strings.HasPrefix(text, "SELECT epoch FROM coordinator_leader") {
		return 80
	}
	return 40
}

// checkSchedule: every minute has exactly one run, whoever led then.
func (w *World) checkSchedule(broken func(rule, subject, format string, args ...any)) {
	rows := w.query(`SELECT to_char(to_timestamp(split_part(idempotency_key, ':', 3)::bigint), 'MI:SS') FROM tasks
		WHERE idempotency_key LIKE 'schedule:%' ORDER BY split_part(idempotency_key, ':', 3)::bigint`)
	for i, row := range rows {
		if want := fmt.Sprintf("%02d:00", i+1); row[0] != want {
			broken("schedule", "tick", "run %d is for %s, not %s", i+1, row[0], want)
			return
		}
	}
	if len(rows) < int(stormEnds/time.Minute) {
		broken("schedule", "tick", "only %d runs by %s", len(rows), clock(stormEnds))
	}
}

// checkSagas: steps run in order, a run that completes did everything, and
// one that doesn't leaves nothing behind that could have been undone.
func (w *World) checkSagas(broken func(rule, subject, format string, args ...any), defs []definition, runStatus map[string]string, executions func(task string) []*execution) {
	type stepRow struct {
		status    string
		do        []string // task IDs
		undo      []string
		inherited bool // another run did it
	}
	runs := make(map[string]map[string]*stepRow)
	name := make(map[string]string)
	for _, row := range w.query(`SELECT s.workflow_id::text, w.type, s.name, s.status::text, COALESCE(s.task_id::text, ''), COALESCE(s.compensation_task_id::text, ''),
		COALESCE((SELECT string_agg(COALESCE(i.task_id::text, ''), ',' ORDER BY item_index) FROM workflow_step_items i WHERE i.step_id = s.id AND i.status IN ('COMPLETED', 'COMPENSATED', 'COMPENSATION_FAILED')), ''),
		COALESCE((SELECT string_agg(COALESCE(i.compensation_task_id::text, ''), ',' ORDER BY item_index) FROM workflow_step_items i WHERE i.step_id = s.id AND i.status IN ('COMPLETED', 'COMPENSATED', 'COMPENSATION_FAILED')), ''),
		(s.inherited_from IS NOT NULL)::int::text
		FROM workflow_steps s JOIN workflows w ON w.id = s.workflow_id ORDER BY s.workflow_id, s.step_number`) {
		if runs[row[0]] == nil {
			runs[row[0]] = make(map[string]*stepRow)
		}
		name[row[0]] = row[1]
		st := &stepRow{status: row[3], inherited: row[8] == "1"}
		if row[4] != "" {
			st.do, st.undo = []string{row[4]}, []string{row[5]}
		}
		if row[6] != "" {
			st.do, st.undo = strings.Split(row[6], ","), strings.Split(row[7], ",")
		}
		runs[row[0]][row[2]] = st
	}

	// worked returns when a task's work was done first and last.
	worked := func(ids []string) (first, last time.Duration, all bool) {
		first, all = -1, true
		for _, id := range ids {
			ok := false
			for _, x := range executions(id) {
				if first < 0 || x.start < first {
					first = x.start
				}
				if x.outcome == "done" {
					last, ok = max(last, x.end), true
				}
			}
			all = all && ok
		}
		return first, last, all
	}

	for _, id := range sortedTasks(runs) {
		i := slices.IndexFunc(defs, func(d definition) bool { return d.name == name[id] })
		if i < 0 {
			continue
		}
		steps := runs[id]
		for _, s := range defs[i].steps {
			st := steps[s.name]
			first, _, all := worked(st.do)
			for _, earlier := range s.after {
				before := steps[earlier]
				if _, last, ok := worked(before.do); first >= 0 && len(before.do) > 0 && (!ok || last > first) {
					broken("order", id, "step %s began at %s, before %s was done", s.name, clock(first), earlier)
				}
			}
			switch runStatus[id] {
			case "COMPLETED":
				if st.status != "COMPLETED" || (s.waitsFor == "" && !all) {
					broken("saga", id, "the run completed, but step %s is %s", s.name, st.status)
				}
			case "FAILED", "CANCELLED":
				switch st.status {
				case "PENDING", "RUNNING", "COMPENSATING":
					broken("saga", id, "the run is %s, but step %s is still %s", runStatus[id], s.name, st.status)
				case "COMPLETED":
					if s.compensate && !st.inherited {
						broken("saga", id, "the run is %s, but step %s was never undone", runStatus[id], s.name)
					}
				}
			}
			if st.status == "COMPENSATED" && s.compensate {
				undoFirst, _, undone := worked(st.undo)
				if !undone {
					broken("saga", id, "step %s counts as undone, but its compensation never finished", s.name)
				}
				for _, later := range defs[i].steps {
					if !slices.Contains(later.after, s.name) || steps[later.name].status != "COMPENSATED" {
						continue
					}
					if _, last, ok := worked(steps[later.name].undo); ok && undoFirst < last {
						broken("order", id, "step %s was undone before %s, which built on it", s.name, later.name)
					}
				}
			}
		}
	}
}

// checkForks: a fork takes over what still stands of the run it came from,
// except the step it starts from and what builds on that. It does the rest
// itself, and leaves the work it took over alone.
func (w *World) checkForks(broken func(rule, subject, format string, args ...any), defs []definition) {
	type key struct{ run, step string }
	type row struct{ status, inherited, outputs, work string }
	steps := make(map[key]row)
	for _, r := range w.query(`SELECT s.workflow_id::text, s.name, s.status::text, COALESCE(s.inherited_from::text, ''), COALESCE(t.outputs, s.step_outputs,
			CASE WHEN a.status = 'COMPLETED' THEN jsonb_strip_nulls(jsonb_build_object('answer', a.answer, 'files', a.spec->'workspace')) END, '{}')::text,
		(num_nonnulls(s.task_id, s.compensation_task_id, s.agent_run_id) + (SELECT count(*) FROM workflow_step_items i WHERE i.step_id = s.id))::text
		FROM workflow_steps s LEFT JOIN tasks t ON t.id = s.task_id LEFT JOIN agent_runs a ON a.id = s.agent_run_id`) {
		steps[key{r[0], r[1]}] = row{r[2], r[3], r[4], r[5]}
	}
	for _, r := range w.query(`SELECT id::text, type, forked_from::text, forked_at FROM workflows WHERE forked_from IS NOT NULL AND (type LIKE 'saga-%' OR type = 'coder') ORDER BY id`) {
		id, from, at := r[0], r[2], r[3]
		d := defs[slices.IndexFunc(defs, func(d definition) bool { return d.name == r[1] })]
		again := make(map[string]bool) // steps come after what they build on
		for _, s := range d.steps {
			before, now := steps[key{from, s.name}], steps[key{id, s.name}]
			stands := before.status == "COMPLETED" || before.status == "COMPENSATED" && !s.compensate
			again[s.name] = s.name == at || !stands || slices.ContainsFunc(s.after, func(a string) bool { return again[a] })
			switch {
			case again[s.name] && now.inherited != "":
				broken("fork", id, "forked at %s, but took over %s from %s", at, s.name, from)
			case again[s.name]:
			case now.inherited != from:
				broken("fork", id, "forked at %s, but did %s again, which stood", at, s.name)
			case now.status != "COMPLETED" || now.work != "0":
				broken("fork", id, "step %s was done by %s, but here it is %s, with work of its own: %s", s.name, from, now.status, now.work)
			case now.outputs != before.outputs:
				broken("fork", id, "step %s came to %s, but the fork has %s", s.name, before.outputs, now.outputs)
			}
		}
	}
}

// checkHistory: what a run's history says last about each thing is what the
// tables say, so nothing went unrecorded.
func (w *World) checkHistory(broken func(rule, subject, format string, args ...any)) {
	for _, r := range w.query(`
		WITH things AS (
			SELECT id AS run, 'run' AS kind, id::text AS thing, status::text AS is FROM workflows
			UNION ALL SELECT workflow_id, 'step', id::text, status::text FROM workflow_steps
			UNION ALL SELECT workflow_id, 'item', step_id || '/' || item_index, status FROM workflow_step_items
			UNION ALL SELECT workflow_id, 'task', id::text, status || ' ' || attempt FROM tasks WHERE workflow_id IS NOT NULL
		), last AS (
			SELECT DISTINCT ON (kind, thing) kind, thing, was FROM (
				SELECT id, split_part(event, '.', 1) AS kind,
					CASE split_part(event, '.', 1) WHEN 'run' THEN workflow_id::text WHEN 'step' THEN step_id::text
						WHEN 'item' THEN step_id || '/' || item_index WHEN 'task' THEN task_id::text END AS thing,
					status || CASE WHEN event LIKE 'task.%' THEN ' ' || attempt ELSE '' END AS was
				FROM workflow_history WHERE status IS NOT NULL) h
			WHERE thing IS NOT NULL ORDER BY kind, thing, id DESC
		)
		SELECT things.run::text, things.kind, things.thing, things.is, COALESCE(last.was, 'PENDING')
		FROM things LEFT JOIN last USING (kind, thing)
		WHERE things.is <> COALESCE(last.was, 'PENDING') ORDER BY 1, 2, 3 LIMIT 5`) {
		broken("history", r[0], "%s %s is %s, but its history ends with %s", r[1], r[2], r[3], r[4])
	}
	// The end alone wouldn't show that something on the way is missing.
	for _, r := range w.query(`
		SELECT t.workflow_id::text, t.id::text, t.retry_count::text, count(h.id)::text
		FROM tasks t LEFT JOIN workflow_history h ON h.workflow_id = t.workflow_id AND h.task_id = t.id AND h.event = 'task.retrying'
		WHERE t.workflow_id IS NOT NULL GROUP BY t.workflow_id, t.id, t.retry_count HAVING count(h.id) <> t.retry_count ORDER BY 1, 2 LIMIT 5`) {
		broken("history", r[0], "task %s was retried %s times, its history has %s", r[1], r[2], r[3])
	}
}
