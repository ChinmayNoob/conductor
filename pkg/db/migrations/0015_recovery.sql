-- A workflow step's running task is asked to stop, not declared stopped: it
-- keeps its status until the worker reports, because it may have finished
-- first, and then its effects need compensating.
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS cancel_requested BOOLEAN NOT NULL DEFAULT FALSE;

-- A dedicated worker's exclusive labels, so that a newly elected leader
-- doesn't send it other tasks before its next heartbeat.
ALTER TABLE workers ADD COLUMN IF NOT EXISTS exclusive JSONB NOT NULL DEFAULT '{}';
