package db

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/lib/pq"
)

// StartReport says that a worker accepted one attempt of a task.
type StartReport struct {
	ID       uuid.UUID
	Attempt  int
	WorkerID int64
}

// CompleteReport is the result of one successful attempt.
type CompleteReport struct {
	ID       uuid.UUID
	Attempt  int
	WorkerID int64 // 0 when unknown
	Output   string
	Outputs  StringMap
}

// MarkTasksStarted records that workers accepted tasks, in one statement: one
// epoch fence and one commit. Item i of the result says whether report i
// changed its task, which must still be waiting for that attempt to start.
//
// Batches of task writes lock their rows in no particular order, so callers
// must not run two at once or they may deadlock.
func (db *DB) MarkTasksStarted(ctx context.Context, reports []StartReport) ([]bool, error) {
	ids, attempts, workers := make([]string, len(reports)), make([]int64, len(reports)), make([]int64, len(reports))
	for i, r := range reports {
		ids[i], attempts[i], workers[i] = r.ID.String(), int64(r.Attempt), r.WorkerID
	}
	query, args := db.fence(
		`UPDATE tasks t SET status = 'STARTED', started_at = NOW(), worker_id = v.worker_id
		 FROM unnest($1::uuid[], $2::int[], $3::bigint[]) AS v(id, attempt, worker_id)
		 WHERE t.id = v.id AND t.status = 'QUEUED' AND t.picked_at IS NOT NULL AND t.attempt = v.attempt `+fenceMarker+`
		 RETURNING t.id`,
		pq.Array(ids), pq.Array(attempts), pq.Array(workers))
	rows, err := db.q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to mark tasks started: %w", err)
	}
	defer rows.Close()
	started := make(map[uuid.UUID]bool, len(reports))
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("failed to mark tasks started: %w", err)
		}
		started[id] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to mark tasks started: %w", err)
	}
	rows.Close() // frees the connection, which unchanged may need
	changed := make([]bool, len(reports))
	for i, r := range reports {
		changed[i] = started[r.ID]
	}
	if len(started) == 0 {
		return changed, db.unchanged(ctx)
	}
	return changed, nil
}

// MarkTasksCompleted stores successful results in one statement: one epoch
// fence and one commit. A result counts only if its task is still waiting for
// that attempt's. Result i answers report i; when a report appears twice, only the first counts as the update. If it returns an error, no
// report was recorded. See MarkTasksStarted about running two at once.
func (db *DB) MarkTasksCompleted(ctx context.Context, reports []CompleteReport) ([]TaskResult, error) {
	type key struct {
		id      uuid.UUID
		attempt int
	}
	n := len(reports)
	ids, attempts, workers := make([]string, n), make([]int64, n), make([]int64, n)
	outputs, maps := make([]string, n), make([]string, n)
	first := make(map[key]int, n)
	for i, r := range reports {
		m, err := r.Outputs.Value()
		if err != nil {
			return nil, err
		}
		ids[i], attempts[i], workers[i], outputs[i], maps[i] = r.ID.String(), int64(r.Attempt), r.WorkerID, r.Output, string(m.([]byte))
		k := key{r.ID, r.Attempt}
		if _, dup := first[k]; !dup {
			first[k] = i
		}
	}
	query, args := db.fence(
		`UPDATE tasks t SET status = 'COMPLETED', completed_at = NOW(), output = v.output, outputs = v.outputs,
		     error_message = NULL, started_at = COALESCE(t.started_at, t.picked_at),
		     worker_id = COALESCE(NULLIF(v.worker_id, 0), t.worker_id)
		 FROM unnest($1::uuid[], $2::int[], $3::bigint[], $4::text[], $5::jsonb[]) AS v(id, attempt, worker_id, output, outputs)
		 WHERE t.id = v.id AND t.status IN ('QUEUED', 'STARTED') AND t.picked_at IS NOT NULL
		   AND t.attempt = v.attempt `+fenceMarker+`
		 RETURNING t.id, t.attempt, t.workflow_id, t.agent_run_id, t.status`,
		pq.Array(ids), pq.Array(attempts), pq.Array(workers), pq.Array(outputs), pq.Array(maps))
	rows, err := db.q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to mark tasks completed: %w", err)
	}
	defer rows.Close()

	results := make([]TaskResult, n)
	updated := false
	for rows.Next() {
		var k key
		r := TaskResult{Updated: true}
		if err := rows.Scan(&k.id, &k.attempt, &r.WorkflowID, &r.AgentRunID, &r.Status); err != nil {
			return nil, fmt.Errorf("failed to mark tasks completed: %w", err)
		}
		results[first[k]] = r
		updated = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to mark tasks completed: %w", err)
	}
	rows.Close() // frees the connection, which unchanged may need
	if !updated {
		return results, db.unchanged(ctx)
	}
	return results, nil
}
