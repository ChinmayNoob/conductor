package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/lib/pq"
)

// Runs of code (migration 0020). Their steps are the journal that a process
// replays its function against.

// WaitSleep is a step that waits for a moment.
const WaitSleep = "sleep"

// CodeRun is what a run of code has besides its steps.
type CodeRun struct {
	Turn    int
	TaskID  *uuid.UUID // of the latest turn
	Waiting []int      // the steps that turn ended to wait for
	Crashes int
	Result  json.RawMessage
	// The state of the turn's task.
	TaskStatus string
	Held       bool // a process has it
}

// CreateCodeRun adds what a new run of code needs. For a fork it copies the
// first steps of the original, which are the fork's journal to begin with.
func (db *DB) CreateCodeRun(ctx context.Context, id uuid.UUID, from *uuid.UUID, steps int) error {
	if _, err := db.q.ExecContext(ctx, `INSERT INTO code_runs (workflow_id) VALUES ($1)`, id); err != nil {
		return fmt.Errorf("failed to create a run of code: %w", err)
	}
	if from == nil || steps == 0 {
		return nil
	}
	_, err := db.q.ExecContext(ctx,
		`INSERT INTO workflow_steps (workflow_id, step_number, name, status, inherited_from, kind, call, args_hash, has_undo,
		     attempt, failures, error_message, result, wait_kind, wait_signal, wait_message, decision, decision_error, decided_by, decided_at)
		 SELECT $1, step_number, name, status, COALESCE(inherited_from, workflow_id), kind, call, args_hash, has_undo,
		     attempt, failures, COALESCE(s.error_message, t.error_message), result, wait_kind, wait_signal, wait_message, decision, decision_error, decided_by, decided_at
		 FROM workflow_steps s LEFT JOIN LATERAL (SELECT error_message FROM tasks WHERE id = s.task_id) t ON true
		 WHERE workflow_id = $2 AND step_number < $3 ORDER BY step_number`, id, *from, steps)
	if err != nil {
		return fmt.Errorf("failed to copy the steps of a run: %w", err)
	}
	return nil
}

// GetCodeRun returns what a run of code has besides its steps, or nil if it
// isn't one.
func (db *DB) GetCodeRun(ctx context.Context, id uuid.UUID) (*CodeRun, error) {
	r := &CodeRun{}
	var waiting pq.Int64Array
	var result nullJSON
	err := db.q.QueryRowContext(ctx,
		`SELECT c.turn, c.task_id, c.waiting, c.crashes, c.result,
		        COALESCE(t.status::text, ''), COALESCE(t.picked_at IS NOT NULL, false)
		 FROM code_runs c LEFT JOIN tasks t ON t.id = c.task_id WHERE c.workflow_id = $1`, id).Scan(
		&r.Turn, &r.TaskID, &waiting, &r.Crashes, &result, &r.TaskStatus, &r.Held)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get a run of code: %w", err)
	}
	for _, n := range waiting {
		r.Waiting = append(r.Waiting, int(n))
	}
	r.Result = result.RawMessage
	return r, nil
}

// StartTurn makes a task the run's current turn.
func (db *DB) StartTurn(ctx context.Context, id uuid.UUID, turn int, taskID uuid.UUID, crashes int) error {
	_, err := db.q.ExecContext(ctx,
		`UPDATE code_runs SET turn = $2, task_id = $3, crashes = $4, waiting = '{}', wake_at = NULL WHERE workflow_id = $1`,
		id, turn, taskID, crashes)
	if err != nil {
		return fmt.Errorf("failed to start a turn: %w", err)
	}
	return nil
}

// SuspendRun records what the turn that just ended waits for: steps, and a
// moment unless wakeIn is 0.
func (db *DB) SuspendRun(ctx context.Context, id uuid.UUID, waiting []int, wakeIn time.Duration) error {
	steps := make(pq.Int64Array, len(waiting))
	for i, n := range waiting {
		steps[i] = int64(n)
	}
	_, err := db.q.ExecContext(ctx,
		`UPDATE code_runs SET waiting = $2, crashes = 0, wake_at = NOW() + make_interval(secs => NULLIF($3::float8, 0))
		 WHERE workflow_id = $1`, id, steps, wakeIn.Seconds())
	if err != nil {
		return fmt.Errorf("failed to record what a run waits for: %w", err)
	}
	return nil
}

func (db *DB) SetCodeResult(ctx context.Context, id uuid.UUID, result json.RawMessage) error {
	if _, err := db.q.ExecContext(ctx, `UPDATE code_runs SET result = $2 WHERE workflow_id = $1`, id, jsonValue(result)); err != nil {
		return fmt.Errorf("failed to store a result: %w", err)
	}
	return nil
}

// Turn names one attempt at a turn's task. Whoever writes to a journal has to
// say which it holds.
type Turn struct {
	TaskID    uuid.UUID
	Attempt   int
	Namespace string
}

// ErrStaleTurn is returned for writes of a process that no longer has the
// turn: it was taken for dead, or the turn has ended.
var ErrStaleTurn = errors.New("another process has the run now, or it has ended")

// LockTurn returns the run whose turn it is, if the turn is still held, and
// keeps it so until the transaction ends.
func (db *DB) LockTurn(ctx context.Context, t Turn) (*Workflow, error) {
	var id uuid.UUID
	err := db.q.QueryRowContext(ctx, `SELECT workflow_id FROM tasks WHERE id = $1 AND namespace = $2 AND type = 'code'`,
		t.TaskID, t.Namespace).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrStaleTurn
	}
	if err != nil {
		return nil, fmt.Errorf("failed to find a turn: %w", err)
	}
	// The run first, as everything does that locks both.
	wf, err := db.LockWorkflow(ctx, id)
	if err != nil {
		return nil, err
	}
	err = db.q.QueryRowContext(ctx,
		`SELECT id FROM tasks WHERE id = $1 AND attempt = $2 AND `+dispatchedCondition+` FOR UPDATE`, t.TaskID, t.Attempt).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) || err == nil && (wf == nil || wf.Status.Terminal()) {
		return nil, ErrStaleTurn
	}
	if err != nil {
		return nil, fmt.Errorf("failed to check a turn: %w", err)
	}
	return wf, nil
}

// CodeStep is a step as the code asked for it.
type CodeStep struct {
	Number   int
	Kind     string
	Name     string
	Call     string // what it does, for people
	ArgsHash string // empty if the arguments can't be compared
	HasUndo  bool
	Attempt  int
}

// StepStarted tells how StartCodeStep went.
type StepStarted struct {
	// Cancelled is set if the run is being cancelled, or undone: then nothing
	// was started.
	Cancelled bool
	// Conflict describes the step the journal has instead, if it is another.
	Conflict string
	// Settled is the status of the step if it has ended before.
	Settled string
	ID      uuid.UUID
}

// heldTurn finds the run of a turn that is still held. The lock on the task's
// row keeps it held until the statement's transaction has committed: taking
// the turn away means changing that row. The run's row comes first, with the
// lock that inserting a step takes anyway, so that nothing locks the two the
// other way round.
const heldTurn = `run AS MATERIALIZED (
		 SELECT w.id, w.status, w.cancel_requested FROM workflows w
		 WHERE w.id = (SELECT workflow_id FROM tasks WHERE id = $1 AND namespace = $3 AND type = 'code')
		 FOR KEY SHARE
	 ), turn AS MATERIALIZED (
		 SELECT run.id AS workflow_id, run.status, run.cancel_requested FROM run
		 JOIN tasks t ON t.id = $1 AND t.workflow_id = run.id
		 WHERE t.attempt = $2 AND t.status IN ('QUEUED', 'STARTED') AND t.picked_at IS NOT NULL
		 FOR SHARE OF t
	 )`

// StartCodeStep records that a process is about to call a step's function,
// and makes sure that it is the one to do so. Repeating it changes nothing.
//
// It is one statement, because every step pays for it. It isn't fenced by the
// leader's epoch: it says what the holder of the turn does, and that doesn't
// depend on who leads.
func (db *DB) StartCodeStep(ctx context.Context, t Turn, s CodeStep) (StepStarted, error) {
	var out StepStarted
	var id uuid.NullUUID
	err := db.q.QueryRowContext(ctx,
		`WITH `+heldTurn+`, started AS (
			 INSERT INTO workflow_steps AS s (workflow_id, step_number, name, status, kind, call, args_hash, has_undo, attempt)
			 SELECT workflow_id, $4, $5, 'RUNNING', $6, $7, NULLIF($8, ''), $9, $10 FROM turn
			 WHERE status = 'RUNNING' AND NOT cancel_requested
			 ON CONFLICT (workflow_id, step_number) DO UPDATE
			 SET attempt = EXCLUDED.attempt, retry_at = NULL, error_message = NULL, updated_at = NOW()
			 WHERE s.status = 'RUNNING' AND s.kind = EXCLUDED.kind AND s.name = EXCLUDED.name
			   AND COALESCE(s.args_hash = EXCLUDED.args_hash, true)
			 RETURNING s.id
		 )
		 SELECT status <> 'RUNNING' OR cancel_requested, (SELECT id FROM started) FROM turn`,
		t.TaskID, t.Attempt, t.Namespace, s.Number, s.Name, s.Kind, s.Call, s.ArgsHash, s.HasUndo, s.Attempt).Scan(&out.Cancelled, &id)
	if errors.Is(err, sql.ErrNoRows) {
		return out, ErrStaleTurn
	}
	if err != nil {
		return out, fmt.Errorf("failed to start a step: %w", err)
	}
	if out.Cancelled || id.Valid {
		out.ID = id.UUID
		return out, nil
	}
	return db.existingStep(ctx, t, s)
}

// existingStep tells what keeps a step from starting: the journal has it.
func (db *DB) existingStep(ctx context.Context, t Turn, s CodeStep) (StepStarted, error) {
	var out StepStarted
	var kind, name, call, hash string
	err := db.q.QueryRowContext(ctx,
		`SELECT id, status, COALESCE(kind, ''), name, COALESCE(call, ''), COALESCE(args_hash, '') FROM workflow_steps
		 WHERE workflow_id = (SELECT workflow_id FROM tasks WHERE id = $1) AND step_number = $2`, t.TaskID, s.Number).Scan(
		&out.ID, &out.Settled, &kind, &name, &call, &hash)
	if err != nil {
		return out, fmt.Errorf("failed to read a step: %w", err)
	}
	if kind != s.Kind || name != s.Name || hash != "" && s.ArgsHash != "" && hash != s.ArgsHash {
		out.Conflict = call
	}
	return out, nil
}

// CodeStepReport is how a call of a step's function went, or of the one that
// undoes it.
type CodeStepReport struct {
	Number   int
	Status   string // COMPLETED, FAILED, RUNNING (to be tried again), COMPENSATING, COMPENSATED or COMPENSATION_FAILED
	Result   json.RawMessage
	Error    string
	Failures int
	RetryIn  time.Duration
}

// from is the statuses a step must have for a report to count. Its own is one
// of them, so that a report can be repeated.
func (r CodeStepReport) from() []string {
	switch r.Status {
	case "COMPENSATING":
		return []string{"COMPLETED", "COMPENSATING"}
	case "COMPENSATED", "COMPENSATION_FAILED":
		return []string{"COMPLETED", "COMPENSATING", r.Status}
	case "RUNNING":
		return []string{"RUNNING"}
	}
	return []string{"RUNNING", r.Status}
}

// ReportCodeStep records what became of a step. Once it returns, the step's
// function is never called again. A step that got done also shows that the
// run is getting somewhere, so lost turns are counted anew.
func (db *DB) ReportCodeStep(ctx context.Context, t Turn, r CodeStepReport) error {
	var held, changed bool
	err := db.q.QueryRowContext(ctx,
		`WITH `+heldTurn+`, reported AS (
			 UPDATE workflow_steps s
			 SET status = $5::step_status, result = COALESCE($6::json, s.result), error_message = NULLIF($7, ''),
			     failures = GREATEST(s.failures, $8), retry_at = NOW() + make_interval(secs => NULLIF($9::float8, 0)), updated_at = NOW()
			 FROM turn WHERE s.workflow_id = turn.workflow_id AND s.step_number = $4 AND s.status::text = ANY($10)
			   AND (s.kind = 'run' OR $5 LIKE 'COMPENS%') -- the others end by themselves
			 RETURNING s.id
		 ), progress AS (
			 UPDATE code_runs c SET crashes = 0 FROM turn
			 WHERE c.workflow_id = turn.workflow_id AND c.crashes > 0 AND EXISTS (SELECT 1 FROM reported) AND $5 <> 'RUNNING'
		 )
		 SELECT EXISTS (SELECT 1 FROM turn), EXISTS (SELECT 1 FROM reported)`,
		t.TaskID, t.Attempt, t.Namespace, r.Number, r.Status, jsonValue(r.Result), r.Error, r.Failures, r.RetryIn.Seconds(),
		pq.Array(r.from())).Scan(&held, &changed)
	switch {
	case err != nil:
		return fmt.Errorf("failed to record a step: %w", err)
	case !held:
		return ErrStaleTurn
	case !changed:
		return fmt.Errorf("step %d is not one that can become %s: %w", r.Number, r.Status, ErrStaleTurn)
	}
	return nil
}

// AddCodeStep adds a step that goes on without a process: it waits for w, or
// for a task.
func (db *DB) AddCodeStep(ctx context.Context, workflowID uuid.UUID, s CodeStep, w Wait, taskID *uuid.UUID) (uuid.UUID, error) {
	var id uuid.UUID
	err := db.q.QueryRowContext(ctx,
		`INSERT INTO workflow_steps (workflow_id, step_number, name, status, kind, call, args_hash, has_undo, task_id,
		     wait_kind, wait_signal, wait_message, wait_deadline, wait_on_timeout)
		 VALUES ($1, $2, $3, 'RUNNING', $4, $5, NULLIF($6, ''), $7, $8, NULLIF($9, ''), NULLIF($10, ''), NULLIF($11, ''),
		     NOW() + make_interval(secs => NULLIF($12::float8, 0)), NULLIF($13, ''))
		 RETURNING id`, workflowID, s.Number, s.Name, s.Kind, s.Call, s.ArgsHash, s.HasUndo, taskID,
		w.Kind, w.Signal, w.Message, w.Timeout.Seconds(), w.OnTimeout).Scan(&id)
	if err != nil {
		return id, fmt.Errorf("failed to add a step: %w", err)
	}
	return id, nil
}

// FindCodeStep tells whether the journal has a step of this number already,
// and whether it is the same one.
func (db *DB) FindCodeStep(ctx context.Context, t Turn, s CodeStep) (StepStarted, bool, error) {
	found, err := db.existingStep(ctx, t, s)
	if errors.Is(err, sql.ErrNoRows) {
		return found, false, nil
	}
	return found, err == nil, err
}

// SettleCodeStep ends a step that went on without a process, and gives it the
// result that the function will get: what its task came to, how the approval
// was decided, or the signal's payload.
func (db *DB) SettleCodeStep(ctx context.Context, workflowID uuid.UUID, number int, status string) error {
	_, err := db.q.ExecContext(ctx,
		`UPDATE workflow_steps s
		 SET status = $3::step_status, updated_at = NOW(),
		     error_message = CASE WHEN s.kind = 'task' THEN (SELECT t.error_message FROM tasks t WHERE t.id = s.task_id AND t.status <> 'COMPLETED') END,
		     result = CASE
		         WHEN $3 = 'CANCELLED' THEN NULL
		         WHEN s.kind = 'task' THEN (
		             SELECT json_build_object('output', right(COALESCE(t.output, ''), 65536), 'outputs', COALESCE(t.outputs, '{}'))
		             FROM tasks t WHERE t.id = s.task_id)
		         WHEN s.kind = 'approval' THEN json_build_object('approved', s.decision = 'COMPLETED',
		             'by', COALESCE(s.decided_by, ''), 'comment', COALESCE(s.step_outputs->>'comment', ''),
		             'timed_out', COALESCE(s.decided_by = 'timeout', false))
		         WHEN s.kind = 'signal' THEN (
		             SELECT g.payload::json FROM workflow_signals g WHERE g.workflow_id = s.workflow_id AND g.consumed_by = s.id LIMIT 1)
		     END
		 WHERE s.workflow_id = $1 AND s.step_number = $2 AND s.status = 'RUNNING'`, workflowID, number, status)
	if err != nil {
		return fmt.Errorf("failed to settle a step: %w", err)
	}
	return nil
}

// CutOffSteps ends the steps of a finished run that never got to their end.
func (db *DB) CutOffSteps(ctx context.Context, workflowID uuid.UUID) error {
	_, err := db.q.ExecContext(ctx,
		`UPDATE workflow_steps SET updated_at = NOW(),
		     status = CASE status WHEN 'RUNNING' THEN 'CANCELLED' ELSE 'COMPENSATION_FAILED' END::step_status,
		     error_message = CASE status WHEN 'RUNNING' THEN error_message ELSE 'the run ended before it was undone' END
		 WHERE workflow_id = $1 AND status IN ('RUNNING', 'COMPENSATING')`, workflowID)
	if err != nil {
		return fmt.Errorf("failed to end the steps of a run: %w", err)
	}
	return nil
}

// CodeStepState is a step of a run of code, as the engine sees it.
type CodeStepState struct {
	ID        uuid.UUID
	Number    int
	Name      string
	Kind      string
	Status    string
	Outcome   string // of its task, once that has ended, or the decision
	Stopping  bool   // its task was asked to stop
	HasUndo   bool
	Inherited bool
	TaskID    *uuid.UUID
	WaitKind  string
}

// CodeStepStates returns the steps of a run of code without their results,
// which may be large.
func (db *DB) CodeStepStates(ctx context.Context, workflowID uuid.UUID) ([]*CodeStepState, error) {
	rows, err := db.q.QueryContext(ctx,
		`SELECT s.id, s.step_number, s.name, COALESCE(s.kind, ''), s.status,
		        CASE WHEN s.wait_kind IS NOT NULL THEN COALESCE(s.decision, '')
		             WHEN t.status IN ('COMPLETED', 'FAILED', 'CANCELLED') THEN t.status::text ELSE '' END,
		        COALESCE(t.cancel_requested, false), s.has_undo, s.inherited_from IS NOT NULL, s.task_id, COALESCE(s.wait_kind, '')
		 FROM workflow_steps s LEFT JOIN tasks t ON t.id = s.task_id
		 WHERE s.workflow_id = $1 ORDER BY s.step_number`, workflowID)
	if err != nil {
		return nil, fmt.Errorf("failed to load the steps of a run: %w", err)
	}
	defer rows.Close()
	var out []*CodeStepState
	for rows.Next() {
		s := &CodeStepState{}
		if err := rows.Scan(&s.ID, &s.Number, &s.Name, &s.Kind, &s.Status, &s.Outcome, &s.Stopping, &s.HasUndo, &s.Inherited, &s.TaskID, &s.WaitKind); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// JournalStep is a step as the function that is replayed needs it.
type JournalStep struct {
	Number    int
	Kind      string
	Name      string
	Call      string
	ArgsHash  string
	HasUndo   bool
	Status    string
	Result    json.RawMessage
	Error     string
	Attempt   int
	Failures  int
	RetryIn   float64 // seconds until it is to be tried again
	Inherited bool
	StartedAt time.Time
}

// ReadJournal returns the steps of a run with their results.
func (db *DB) ReadJournal(ctx context.Context, workflowID uuid.UUID) ([]JournalStep, error) {
	rows, err := db.q.QueryContext(ctx,
		`SELECT step_number, COALESCE(kind, ''), name, COALESCE(call, ''), COALESCE(args_hash, ''), has_undo, status, result,
		        COALESCE(error_message, decision_error, ''), attempt, failures,
		        GREATEST(COALESCE(EXTRACT(EPOCH FROM retry_at - NOW()), 0), 0)::float8, inherited_from IS NOT NULL, created_at
		 FROM workflow_steps WHERE workflow_id = $1 ORDER BY step_number`, workflowID)
	if err != nil {
		return nil, fmt.Errorf("failed to read a journal: %w", err)
	}
	defer rows.Close()
	var out []JournalStep
	for rows.Next() {
		var s JournalStep
		var result nullJSON
		if err := rows.Scan(&s.Number, &s.Kind, &s.Name, &s.Call, &s.ArgsHash, &s.HasUndo, &s.Status, &result, &s.Error, &s.Attempt,
			&s.Failures, &s.RetryIn, &s.Inherited, &s.StartedAt); err != nil {
			return nil, err
		}
		s.Result = result.RawMessage
		out = append(out, s)
	}
	return out, rows.Err()
}

// PickTurns claims up to limit turns for a process that has these labels (see
// workflow.CodeLabel). Limits of queues and namespaces hold for turns as for
// any task.
func (db *DB) PickTurns(ctx context.Context, kinds []WorkerMatch, limit int) ([]*Task, error) {
	return db.pick(ctx, pickTurnsQuery, PickOptions{Workers: kinds}, limit)
}

var pickTurnsQuery = strings.Replace(pickQuery, "AND t.picked_at IS NULL", "AND t.picked_at IS NULL AND t.type = 'code'", 1)

// NextTurnDue returns how long it is until the next queued turn may start, or
// nil if there is none to come.
func (db *DB) NextTurnDue(ctx context.Context) (*time.Duration, error) {
	d, err := scanSeconds(db.q.QueryRowContext(ctx,
		`SELECT EXTRACT(EPOCH FROM min(scheduled_at) - NOW()::timestamp)::float8 FROM tasks
		 WHERE type = 'code' AND status = 'QUEUED' AND picked_at IS NULL AND scheduled_at > NOW()`))
	if err != nil {
		return nil, fmt.Errorf("failed to find the next turn: %w", err)
	}
	return d, nil
}

// NextWaitDue returns how long it is until a waiting step's time is up, or
// until a run wants to be woken, or nil if none will.
func (db *DB) NextWaitDue(ctx context.Context) (*time.Duration, error) {
	d, err := scanSeconds(db.q.QueryRowContext(ctx,
		`SELECT EXTRACT(EPOCH FROM LEAST(
		     (SELECT min(wait_deadline) FROM workflow_steps WHERE wait_kind IS NOT NULL AND decision IS NULL AND status = 'RUNNING'),
		     (SELECT min(wake_at) FROM code_runs WHERE wake_at IS NOT NULL)) - NOW())::float8`))
	if err != nil {
		return nil, fmt.Errorf("failed to find the next wait to end: %w", err)
	}
	return d, nil
}

// TakeDueRuns returns runs that wanted to be woken by now, and lets them wait
// for nothing any more: the next look at each starts its next turn.
func (db *DB) TakeDueRuns(ctx context.Context, limit int) ([]uuid.UUID, error) {
	rows, err := db.q.QueryContext(ctx,
		`WITH due AS (
			 SELECT workflow_id FROM code_runs WHERE wake_at <= NOW() ORDER BY wake_at, workflow_id LIMIT $1 FOR UPDATE SKIP LOCKED
		 ), taken AS (
			 UPDATE code_runs c SET wake_at = NULL, waiting = '{}' FROM due WHERE c.workflow_id = due.workflow_id RETURNING c.workflow_id
		 )
		 SELECT workflow_id FROM taken ORDER BY workflow_id`, limit)
	if err != nil {
		return nil, fmt.Errorf("failed to find runs to wake: %w", err)
	}
	defer rows.Close()
	var out []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}
