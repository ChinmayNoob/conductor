package db

import (
	"context"
	"fmt"
	"time"
)

// DeleteOldTasks deletes up to limit tasks that finished more than age ago,
// with their attempts and explanations, and returns how many it deleted.
// Tasks of a workflow run go with the run (see DeleteOldWorkflows).
//
// A task finishes after it was due, so scheduled_at < cutoff narrows the
// search through an index that exists anyway.
func (db *DB) DeleteOldTasks(ctx context.Context, age time.Duration, limit int) (int, error) {
	var n int
	err := db.q.QueryRowContext(ctx,
		`WITH old AS MATERIALIZED (
			 SELECT id FROM tasks
			 WHERE scheduled_at < NOW() - make_interval(secs => $1)
			   AND status IN ('COMPLETED', 'FAILED', 'CANCELLED')
			   AND workflow_id IS NULL
			   AND COALESCE(GREATEST(completed_at, failed_at, cancelled_at), scheduled_at) < NOW() - make_interval(secs => $1)
			 ORDER BY scheduled_at LIMIT $2
			 FOR UPDATE SKIP LOCKED
		 ), attempts AS (
			 DELETE FROM task_attempts USING old WHERE task_id = old.id
		 ), explanations AS (
			 DELETE FROM task_explanations USING old WHERE task_id = old.id
		 ), gone AS (
			 DELETE FROM tasks USING old WHERE tasks.id = old.id RETURNING 1
		 )
		 SELECT count(*) FROM gone`, age.Seconds(), limit).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("failed to delete old tasks: %w", err)
	}
	return n, nil
}

// DeleteOldWorkflows deletes up to limit runs that finished more than age
// ago with everything that belongs to them (steps, their items, tasks, signals, agent
// conversations), and returns how many runs it deleted. Their history goes too,
// by a trigger. Runs forked from them stay: they have their own copy of what
// they took over.
//
// These tables refer to each other in circles. Postgres checks foreign keys
// at the end of a statement, so deleting them all in one needs no order.
func (db *DB) DeleteOldWorkflows(ctx context.Context, age time.Duration, limit int) (int, error) {
	var n int
	err := db.q.QueryRowContext(ctx,
		`WITH old AS MATERIALIZED (
			 SELECT id FROM workflows w
			 WHERE status NOT IN ('RUNNING', 'COMPENSATING')
			   AND updated_at < NOW() - make_interval(secs => $1)
			   AND NOT EXISTS (SELECT 1 FROM tasks t WHERE t.workflow_id = w.id AND t.status IN ('QUEUED', 'STARTED'))
			 ORDER BY updated_at LIMIT $2
			 FOR UPDATE SKIP LOCKED
		 ), old_tasks AS MATERIALIZED (
			 SELECT t.id FROM tasks t JOIN old ON t.workflow_id = old.id
		 ), attempts AS (
			 DELETE FROM task_attempts USING old_tasks WHERE task_id = old_tasks.id
		 ), explanations AS (
			 DELETE FROM task_explanations USING old_tasks WHERE task_id = old_tasks.id
		 ), signals AS (
			 DELETE FROM workflow_signals USING old WHERE workflow_id = old.id
		 ), items AS (
			 DELETE FROM workflow_step_items USING old WHERE workflow_id = old.id
		 ), steps AS (
			 DELETE FROM workflow_steps USING old WHERE workflow_id = old.id
		 ), agents AS (
			 DELETE FROM agent_runs USING old WHERE workflow_id = old.id
		 ), run_tasks AS (
			 DELETE FROM tasks USING old_tasks WHERE tasks.id = old_tasks.id
		 ), gone AS (
			 DELETE FROM workflows USING old WHERE workflows.id = old.id RETURNING 1
		 )
		 SELECT count(*) FROM gone`, age.Seconds(), limit).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("failed to delete old workflows: %w", err)
	}
	return n, nil
}
