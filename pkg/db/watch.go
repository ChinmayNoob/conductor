package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// WatchToken is a digest of everything a run's detail view shows: it changes
// whenever the view might. Reading it is one query through the workflow_id
// indexes, so a watched run can be checked several times a second, and
// nothing has to announce its changes (a NOTIFY per change would serialize
// commits, see migration 0006). It also returns the database's time. An
// unknown run has no token.
func (db *DB) WatchToken(ctx context.Context, workflowID uuid.UUID) (token string, now time.Time, err error) {
	err = db.q.QueryRowContext(ctx,
		`SELECT md5(concat_ws('|', w.updated_at, w.status, w.cancel_requested, w.error_message,
		          (SELECT string_agg(concat_ws(',', s.updated_at, s.status, s.task_id, s.compensation_task_id,
		                                       s.agent_run_id, s.wait_kind, s.decision), ';' ORDER BY s.step_number)
		           FROM workflow_steps s WHERE s.workflow_id = w.id),
		          (SELECT string_agg(concat_ws(',', i.step_id, i.status, i.n), ';' ORDER BY i.step_id, i.status)
		           FROM (SELECT step_id, status, count(*) AS n FROM workflow_step_items
		                 WHERE workflow_id = w.id GROUP BY 1, 2) i),
		          (SELECT string_agg(concat_ws(',', a.updated_at, a.status, a.turn, a.phase, a.tool_calls), ';' ORDER BY a.id)
		           FROM agent_runs a WHERE a.workflow_id = w.id),
		          (SELECT string_agg(concat_ws(',', t.status, t.picked, t.n, t.attempts, t.tokens), ';' ORDER BY t.status, t.picked)
		           FROM (SELECT status, picked_at IS NOT NULL AS picked, count(*) AS n, sum(attempt) AS attempts,
		                        sum(input_tokens + output_tokens) AS tokens
		                 FROM tasks WHERE workflow_id = w.id GROUP BY 1, 2) t))),
		        now()
		 FROM workflows w WHERE w.id = $1`, workflowID).Scan(&token, &now)
	if errors.Is(err, sql.ErrNoRows) {
		return "", now, nil
	}
	if err != nil {
		return "", now, fmt.Errorf("failed to check a workflow for changes: %w", err)
	}
	return token, now, nil
}

// RunTask is a task of a workflow run with its place in the run.
type RunTask struct {
	ID         uuid.UUID
	Attempt    int
	Running    bool // on a worker now; otherwise it has ended
	Step       string
	Item       *int // of a step with for_each
	Undo       bool // it compensates the step
	AgentTurn  int  // 0 unless an agent made the call
	AgentRole  string
	ToolCallID string
}

// RunTasks lists a run's tasks that are on a worker, longest running first,
// and those that ended since a time, latest first; at most limit of each.
func (db *DB) RunTasks(ctx context.Context, workflowID uuid.UUID, since time.Time, limit int) ([]RunTask, error) {
	rows, err := db.q.QueryContext(ctx,
		`WITH picked AS (
		     (SELECT id, attempt, agent_run_id, agent_turn, agent_role, tool_call_id, true AS running, picked_at AS at
		      FROM tasks WHERE workflow_id = $1 AND status IN ('QUEUED', 'STARTED') AND picked_at IS NOT NULL
		      ORDER BY picked_at, id LIMIT $3)
		     UNION ALL
		     (SELECT id, attempt, agent_run_id, agent_turn, agent_role, tool_call_id, false, COALESCE(completed_at, failed_at, cancelled_at)
		      FROM tasks WHERE workflow_id = $1 AND status IN ('COMPLETED', 'FAILED', 'CANCELLED') AND attempt > 0
		        AND COALESCE(completed_at, failed_at, cancelled_at) >= $2
		      ORDER BY 8 DESC, id LIMIT $3)
		 )
		 SELECT t.id, t.attempt, t.running, COALESCE(s.name, ''), i.item_index,
		        COALESCE(s.compensation_task_id = t.id OR i.compensation_task_id = t.id, false),
		        COALESCE(t.agent_turn, 0), COALESCE(t.agent_role, ''), COALESCE(t.tool_call_id, '')
		 FROM picked t
		 LEFT JOIN agent_runs a ON a.id = t.agent_run_id
		 LEFT JOIN LATERAL (
		     SELECT step_id, item_index, compensation_task_id FROM workflow_step_items
		     WHERE task_id = t.id OR compensation_task_id = t.id OR agent_run_id = t.agent_run_id LIMIT 1) i ON true
		 LEFT JOIN LATERAL (
		     SELECT name, compensation_task_id FROM workflow_steps
		     WHERE workflow_id = $1 AND (id = COALESCE(i.step_id, a.step_id) OR task_id = t.id OR compensation_task_id = t.id) LIMIT 1) s ON true
		 ORDER BY t.running DESC, t.at, t.id`, workflowID, since.UTC(), limit)
	if err != nil {
		return nil, fmt.Errorf("failed to list a workflow's tasks: %w", err)
	}
	defer rows.Close()
	var out []RunTask
	for rows.Next() {
		var t RunTask
		if err := rows.Scan(&t.ID, &t.Attempt, &t.Running, &t.Step, &t.Item, &t.Undo, &t.AgentTurn, &t.AgentRole, &t.ToolCallID); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}
