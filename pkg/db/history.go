package db

import (
	"context"
	"encoding/json"
	"fmt"
	"math"

	"github.com/ChinmayNoob/conductor/pkg/history"
	"github.com/google/uuid"
)

// The history of runs is written by triggers (migration 0019), so there is
// nothing here that writes it.

// HistoryExtent is how much history a run has.
type HistoryExtent struct {
	Entries   int
	Recording history.Recording
}

func (db *DB) GetHistoryExtent(ctx context.Context, workflowID uuid.UUID) (HistoryExtent, error) {
	var x HistoryExtent
	var first string
	if err := db.q.QueryRowContext(ctx,
		`SELECT count(*), COALESCE((SELECT event FROM workflow_history WHERE workflow_id = $1 ORDER BY id LIMIT 1), '')
		 FROM workflow_history WHERE workflow_id = $1`, workflowID).Scan(&x.Entries, &first); err != nil {
		return x, fmt.Errorf("failed to count history: %w", err)
	}
	x.Recording = history.RecordingOf(first)
	return x, nil
}

// ListHistory returns up to limit entries of a run's history that come after
// the one numbered after, oldest first. Entries about a task say which step
// it belongs to.
func (db *DB) ListHistory(ctx context.Context, workflowID uuid.UUID, after int64, limit int) ([]history.Entry, error) {
	return db.listHistory(ctx, workflowID, after, math.MaxInt64, limit, true)
}

// HistoryUntil returns a run's entries up to the one numbered seq, for
// history.Replay. That needs no telling which step a task belongs to, so
// they don't.
func (db *DB) HistoryUntil(ctx context.Context, workflowID uuid.UUID, seq int64) ([]history.Entry, error) {
	return db.listHistory(ctx, workflowID, 0, seq, math.MaxInt32, false)
}

// listHistory finds the step of a task as RunTasks does.
func (db *DB) listHistory(ctx context.Context, workflowID uuid.UUID, after, until int64, limit int, places bool) ([]history.Entry, error) {
	rows, err := db.q.QueryContext(ctx,
		`WITH h AS (
		     SELECT * FROM workflow_history WHERE workflow_id = $1 AND id > $2 AND id <= $3 ORDER BY id LIMIT $4
		 )
		 SELECT h.id, h.at, h.event, COALESCE(h.status, ''), COALESCE(s.name, ''), COALESCE(h.item_index, i.item_index),
		        COALESCE(t.id IN (s.compensation_task_id, i.compensation_task_id), false),
		        h.task_id, h.compensation_task_id, h.agent_run_id, COALESCE(h.attempt, 0), COALESCE(h.worker_id, 0),
		        COALESCE(h.error, ''), h.detail, COALESCE(t.agent_turn, 0), COALESCE(t.agent_role, ''), COALESCE(t.tool_call_id, '')
		 FROM h
		 LEFT JOIN tasks t ON $5 AND h.step_id IS NULL AND t.id = h.task_id
		 LEFT JOIN agent_runs a ON a.id = t.agent_run_id
		 LEFT JOIN LATERAL (
		     SELECT step_id, item_index, compensation_task_id FROM workflow_step_items
		     WHERE task_id = t.id OR compensation_task_id = t.id OR agent_run_id = COALESCE(t.agent_run_id, h.agent_run_id) LIMIT 1
		 ) i ON $5 AND h.item_index IS NULL
		 LEFT JOIN LATERAL (
		     SELECT name, compensation_task_id FROM workflow_steps
		     WHERE id = COALESCE(h.step_id, i.step_id, a.step_id)
		     UNION ALL
		     SELECT name, compensation_task_id FROM workflow_steps
		     WHERE COALESCE(h.step_id, i.step_id, a.step_id) IS NULL AND (task_id = t.id OR compensation_task_id = t.id)
		     LIMIT 1
		 ) s ON true
		 ORDER BY h.id`, workflowID, after, until, limit, places)
	if err != nil {
		return nil, fmt.Errorf("failed to read history: %w", err)
	}
	defer rows.Close()
	var out []history.Entry
	for rows.Next() {
		var e history.Entry
		var detail nullJSON
		var turn int
		var role, call string
		if err := rows.Scan(&e.Seq, &e.At, &e.Event, &e.Status, &e.Step, &e.Item, &e.Undo, &e.TaskID, &e.CompensationTaskID,
			&e.AgentRunID, &e.Attempt, &e.WorkerID, &e.Error, &detail, &turn, &role, &call); err != nil {
			return nil, fmt.Errorf("failed to read history: %w", err)
		}
		if len(detail.RawMessage) > 0 {
			if err := json.Unmarshal(detail.RawMessage, &e.Detail); err != nil {
				return nil, fmt.Errorf("failed to read history entry %d: %w", e.Seq, err)
			}
		}
		if role != "" {
			e.Detail.Turn, e.Detail.Role, e.Detail.Call = turn, role, call
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read history: %w", err)
	}
	return out, nil
}
