package db

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	"github.com/google/uuid"
	"github.com/lib/pq"
)

// StepItem is one item of a step with for_each, joined with the state of its
// task (or agent run) and compensation task.
type StepItem struct {
	Index              int
	Value              json.RawMessage // empty unless asked for, like Outputs
	Status             string
	TaskID             *uuid.UUID
	CompensationTaskID *uuid.UUID
	AgentRunID         *uuid.UUID
	TaskStatus         string
	CompensationStatus string
	Error              string
	CancelRequested    bool // its running task was asked to stop
	Outputs            StringMap
}

// StartFanOut stores a step's items and marks the step RUNNING.
func (db *DB) StartFanOut(ctx context.Context, workflowID, stepID uuid.UUID, items []json.RawMessage) error {
	values := make([]string, len(items))
	for i, v := range items {
		values[i] = string(v)
	}
	if _, err := db.q.ExecContext(ctx,
		`INSERT INTO workflow_step_items (step_id, workflow_id, item_index, value)
		 SELECT $1, $2, n - 1, v::jsonb FROM unnest($3::text[]) WITH ORDINALITY AS u(v, n)`,
		stepID, workflowID, pq.Array(values)); err != nil {
		return fmt.Errorf("failed to store the step's items: %w", err)
	}
	return db.UpdateStepStatus(ctx, stepID, "RUNNING")
}

// GetStepItems returns a step's items in order, or only those at the given
// indexes. Without full it leaves out their values and outputs, which can be
// large.
func (db *DB) GetStepItems(ctx context.Context, stepID uuid.UUID, full bool, only ...int) ([]*StepItem, error) {
	rows, err := db.q.QueryContext(ctx,
		`SELECT i.item_index, CASE WHEN $2 THEN i.value ELSE 'null' END, i.status, i.task_id, i.compensation_task_id, i.agent_run_id,
		        CASE WHEN a.id IS NOT NULL THEN CASE WHEN a.status = 'RUNNING' THEN 'STARTED' ELSE a.status END
		             ELSE COALESCE(t.status::text, '') END,
		        COALESCE(c.status::text, ''),
		        COALESCE(t.error_message, a.error_message, i.error_message, ''),
		        COALESCE(t.cancel_requested, false),
		        CASE WHEN $2 THEN COALESCE(t.outputs, CASE WHEN a.answer IS NOT NULL THEN jsonb_build_object('answer', a.answer) END, '{}') ELSE '{}' END
		 FROM workflow_step_items i
		 LEFT JOIN tasks t ON t.id = i.task_id
		 LEFT JOIN tasks c ON c.id = i.compensation_task_id
		 LEFT JOIN agent_runs a ON a.id = i.agent_run_id
		 WHERE i.step_id = $1 AND ($3::int[] IS NULL OR i.item_index = ANY($3))
		 ORDER BY i.item_index`, stepID, full, pq.Array(only))
	if err != nil {
		return nil, fmt.Errorf("failed to load step items: %w", err)
	}
	defer rows.Close()
	var out []*StepItem
	for rows.Next() {
		i := &StepItem{}
		var value nullJSON
		if err := rows.Scan(&i.Index, &value, &i.Status, &i.TaskID, &i.CompensationTaskID, &i.AgentRunID, &i.TaskStatus,
			&i.CompensationStatus, &i.Error, &i.CancelRequested, &i.Outputs); err != nil {
			return nil, fmt.Errorf("failed to scan step item: %w", err)
		}
		i.Value = value.RawMessage
		out = append(out, i)
	}
	return out, rows.Err()
}

// SetItemStatuses gives items of a step new statuses.
func (db *DB) SetItemStatuses(ctx context.Context, stepID uuid.UUID, statuses map[int]string) error {
	if len(statuses) == 0 {
		return nil
	}
	indexes, values := make([]int64, 0, len(statuses)), make([]string, 0, len(statuses))
	for _, i := range slices.Sorted(maps.Keys(statuses)) {
		indexes, values = append(indexes, int64(i)), append(values, statuses[i])
	}
	if _, err := db.q.ExecContext(ctx,
		`UPDATE workflow_step_items i SET status = v.status, updated_at = NOW()
		 FROM unnest($2::int[], $3::text[]) AS v(item_index, status)
		 WHERE i.step_id = $1 AND i.item_index = v.item_index`,
		stepID, pq.Array(indexes), pq.Array(values)); err != nil {
		return fmt.Errorf("failed to update step items: %w", err)
	}
	return nil
}

// FailItem marks an item that couldn't get a task FAILED, or
// COMPENSATION_FAILED if it was to be undone.
func (db *DB) FailItem(ctx context.Context, stepID uuid.UUID, index int, status, reason string) error {
	return db.updateItem(ctx, `status = $3, error_message = $4`, stepID, index, status, reason)
}

// StartItem links an item to its new task and marks it RUNNING.
func (db *DB) StartItem(ctx context.Context, stepID uuid.UUID, index int, taskID uuid.UUID) error {
	return db.updateItem(ctx, `status = 'RUNNING', task_id = $3`, stepID, index, taskID)
}

// StartItemCompensation links an item to the task that undoes it.
func (db *DB) StartItemCompensation(ctx context.Context, stepID uuid.UUID, index int, taskID uuid.UUID) error {
	return db.updateItem(ctx, `status = 'COMPENSATING', compensation_task_id = $3`, stepID, index, taskID)
}

func (db *DB) updateItem(ctx context.Context, set string, stepID uuid.UUID, index int, args ...any) error {
	_, err := db.q.ExecContext(ctx,
		`UPDATE workflow_step_items SET `+set+`, updated_at = NOW() WHERE step_id = $1 AND item_index = $2`,
		append([]any{stepID, index}, args...)...)
	if err != nil {
		return fmt.Errorf("failed to update step item: %w", err)
	}
	return nil
}

// SetStepResult stores what a for_each step's items came to: its outputs and
// its error.
func (db *DB) SetStepResult(ctx context.Context, stepID uuid.UUID, outputs StringMap, reason string) error {
	if _, err := db.q.ExecContext(ctx,
		`UPDATE workflow_steps SET step_outputs = $2, decision_error = NULLIF($3, ''), updated_at = NOW() WHERE id = $1`,
		stepID, outputs, reason); err != nil {
		return fmt.Errorf("failed to store the step's result: %w", err)
	}
	return nil
}

// CountItems counts a run's items by step and status.
func (db *DB) CountItems(ctx context.Context, workflowID uuid.UUID) (map[uuid.UUID]map[string]int, error) {
	rows, err := db.q.QueryContext(ctx,
		`SELECT step_id, status, count(*) FROM workflow_step_items WHERE workflow_id = $1 GROUP BY 1, 2`, workflowID)
	if err != nil {
		return nil, fmt.Errorf("failed to count step items: %w", err)
	}
	defer rows.Close()
	out := make(map[uuid.UUID]map[string]int)
	for rows.Next() {
		var step uuid.UUID
		var status string
		var n int
		if err := rows.Scan(&step, &status, &n); err != nil {
			return nil, err
		}
		if out[step] == nil {
			out[step] = make(map[string]int)
		}
		out[step][status] = n
	}
	return out, rows.Err()
}
