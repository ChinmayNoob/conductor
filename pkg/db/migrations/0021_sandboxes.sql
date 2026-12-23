-- What became of the programs that sandbox tasks ran, and the files they left.
-- docs/adr/0008-sandbox.md has the reasons.
--
-- A record belongs to the attempt that ended the task, and is written in the
-- same transaction. Files are a few megabytes at most (the workers see to
-- that), so they live here and need no storage of their own.
CREATE TABLE IF NOT EXISTS sandbox_runs (
    task_id UUID PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
    attempt INT NOT NULL,
    result JSONB NOT NULL        -- exit code, why it was stopped, stdout, stderr, limits
);

CREATE TABLE IF NOT EXISTS sandbox_files (
    task_id UUID NOT NULL REFERENCES sandbox_runs(task_id) ON DELETE CASCADE,
    path TEXT NOT NULL,          -- relative and checked, see workflow.CheckFilePath
    content BYTEA NOT NULL,
    PRIMARY KEY (task_id, path)
);
