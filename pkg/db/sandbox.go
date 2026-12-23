package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/lib/pq"
)

// SandboxRun is what became of the program of a sandbox task (migration 0021).
type SandboxRun struct {
	Result json.RawMessage // a workflow.SandboxResult
}

// File is a file that a sandboxed program left.
type File struct {
	Path    string
	Content []byte
}

// SaveSandboxRun stores what an attempt's program did and left, in place of
// what an earlier attempt did. Call it in the transaction that ends the task
// with that attempt, and only if it did.
func (db *DB) SaveSandboxRun(ctx context.Context, taskID uuid.UUID, attempt int, result json.RawMessage, files []File) error {
	paths, contents := make([]string, len(files)), make([][]byte, len(files))
	for i, f := range files {
		paths[i], contents[i] = f.Path, f.Content
		if contents[i] == nil {
			contents[i] = []byte{} // empty, not NULL
		}
	}
	for _, q := range []struct {
		text string
		args []any
	}{
		{`DELETE FROM sandbox_runs WHERE task_id = $1`, []any{taskID}},
		{`INSERT INTO sandbox_runs (task_id, attempt, result) VALUES ($1, $2, $3)`, []any{taskID, attempt, jsonValue(result)}},
		{`INSERT INTO sandbox_files (task_id, path, content) SELECT $1, * FROM unnest($2::text[], $3::bytea[])`,
			[]any{taskID, pq.Array(paths), pq.ByteaArray(contents)}},
	} {
		if _, err := db.q.ExecContext(ctx, q.text, q.args...); err != nil {
			return fmt.Errorf("failed to store a sandbox's result: %w", err)
		}
	}
	return nil
}

// GetSandboxRun returns what became of a task's program, or nil if the task
// hasn't ended or its last attempt ran none. What an attempt did before the
// task was requeued doesn't count.
func (db *DB) GetSandboxRun(ctx context.Context, taskID uuid.UUID) (*SandboxRun, error) {
	r := &SandboxRun{}
	err := db.q.QueryRowContext(ctx,
		`SELECT r.result FROM sandbox_runs r JOIN tasks t ON t.id = r.task_id AND t.attempt = r.attempt
		 WHERE r.task_id = $1 AND t.status IN ('COMPLETED', 'FAILED', 'CANCELLED')`, taskID).Scan(&r.Result)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get a sandbox's result: %w", err)
	}
	return r, nil
}

// SandboxFiles returns the files a task's program left, by path.
func (db *DB) SandboxFiles(ctx context.Context, taskID uuid.UUID) ([]File, error) {
	rows, err := db.q.QueryContext(ctx, `SELECT path, content FROM sandbox_files WHERE task_id = $1 ORDER BY path COLLATE "C"`, taskID)
	if err != nil {
		return nil, fmt.Errorf("failed to get a sandbox's files: %w", err)
	}
	defer rows.Close()
	var out []File
	for rows.Next() {
		var f File
		if err := rows.Scan(&f.Path, &f.Content); err != nil {
			return nil, fmt.Errorf("failed to get a sandbox's files: %w", err)
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// SandboxFile returns one of the files a task's program left, or nil if there
// is none by that path.
func (db *DB) SandboxFile(ctx context.Context, taskID uuid.UUID, path string) (*File, error) {
	f := &File{Path: path}
	err := db.q.QueryRowContext(ctx, `SELECT content FROM sandbox_files WHERE task_id = $1 AND path = $2`, taskID, path).Scan(&f.Content)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get a sandbox's file: %w", err)
	}
	return f, nil
}
