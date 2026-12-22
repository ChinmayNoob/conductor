-- Workflows as code: a run whose steps aren't known beforehand, because a
-- function in somebody's process decides them as it goes.
-- docs/adr/0007-workflows-as-code.md has the reasons.
--
-- The steps of such a run are its journal. When the function runs again, after
-- a crash or a wait, each step that has a result hands it back instead of
-- doing its work once more. The columns below are NULL for steps that a
-- definition lists.
ALTER TABLE workflow_steps
    ADD COLUMN IF NOT EXISTS kind TEXT,                -- run, sleep, approval, signal or task
    ADD COLUMN IF NOT EXISTS call TEXT,                -- for people: pack("box-1")
    ADD COLUMN IF NOT EXISTS args_hash TEXT,           -- to notice that the code asks for something else now
    ADD COLUMN IF NOT EXISTS has_undo BOOLEAN NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS attempt INT NOT NULL DEFAULT 0,   -- how often its function was called
    ADD COLUMN IF NOT EXISTS failures INT NOT NULL DEFAULT 0,  -- and how often that failed: only these use up retries
    ADD COLUMN IF NOT EXISTS retry_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS error_message TEXT,
    -- JSON and not JSONB, which would sort an object's keys: a loop over them
    -- must go the same way when the function is replayed.
    ADD COLUMN IF NOT EXISTS result JSON;

-- What a run of code has besides its steps. Its function runs in turns: from
-- its start, or from where it had to wait, to where it has to wait next. Each
-- turn is a task (of type code) that a process claims.
CREATE TABLE IF NOT EXISTS code_runs (
    workflow_id UUID PRIMARY KEY REFERENCES workflows(id) ON DELETE CASCADE,
    turn INT NOT NULL DEFAULT 0,             -- the number of the latest turn
    task_id UUID,                            -- its task
    waiting INT[] NOT NULL DEFAULT '{}',     -- the steps it ended to wait for
    wake_at TIMESTAMPTZ,                     -- or the moment: a step is to be tried again
    crashes INT NOT NULL DEFAULT 0,          -- turns lost in a row without a step getting done
    result JSON                              -- what the function returned
);
CREATE INDEX IF NOT EXISTS idx_code_runs_wake ON code_runs (wake_at) WHERE wake_at IS NOT NULL;

-- Processes ask for turns by themselves, so what they look for shouldn't be
-- hidden behind a long queue of other tasks.
CREATE INDEX IF NOT EXISTS idx_tasks_code_turns ON tasks (dispatch_key)
    WHERE type = 'code' AND status = 'QUEUED' AND picked_at IS NULL;

-- --- History ---
--
-- No definition lists these steps, so the entry that begins one says what it
-- is. A step that failed and will be tried again stays RUNNING: that gets an
-- entry too, and so does each new attempt.
CREATE OR REPLACE FUNCTION conductor_history_step() RETURNS trigger AS $$
DECLARE
    what TEXT;
    more JSONB;
BEGIN
    IF TG_OP = 'INSERT' AND NEW.inherited_from IS NOT NULL THEN
        what := 'inherited';
        more := COALESCE(conductor_wait_detail(NEW), '{}') || jsonb_build_object('from', NEW.inherited_from);
    ELSIF TG_OP = 'INSERT' THEN
        what := CASE WHEN NEW.wait_kind IS NOT NULL THEN 'waiting' WHEN NEW.status = 'RUNNING' THEN 'started' ELSE lower(NEW.status::text) END;
        more := conductor_wait_detail(NEW);
    ELSIF NEW.decision IS DISTINCT FROM OLD.decision THEN
        what := 'decided';
        more := conductor_wait_detail(NEW);
    ELSIF NEW.status = 'RUNNING' AND NEW.failures > OLD.failures THEN
        what := 'retrying';
        more := jsonb_strip_nulls(jsonb_build_object('due', NEW.retry_at));
    ELSIF NEW.status = 'RUNNING' AND NEW.wait_kind IS NOT NULL THEN
        what := 'waiting';
        more := conductor_wait_detail(NEW);
    ELSIF NEW.status = 'RUNNING' THEN
        what := 'started';
    ELSE
        what := lower(NEW.status::text);
        IF NEW.status = 'COMPENSATED' AND OLD.status = 'COMPLETED' THEN
            more := '{"nothing_to_undo": true}';  -- it has no compensation
        END IF;
    END IF;
    IF NEW.kind IS NOT NULL AND what IN ('started', 'waiting', 'inherited') THEN
        more := COALESCE(more, '{}') || jsonb_strip_nulls(jsonb_build_object('kind', NEW.kind, 'call', NEW.call));
    END IF;
    INSERT INTO workflow_history (workflow_id, event, status, step_id, task_id, compensation_task_id, agent_run_id, attempt, error, detail)
    VALUES (NEW.workflow_id, 'step.' || what, NEW.status, NEW.id, NEW.task_id, NEW.compensation_task_id, NEW.agent_run_id,
            NULLIF(NEW.attempt, 0), left(COALESCE(NEW.decision_error, NEW.error_message), 500), more);
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS workflow_steps_history_update ON workflow_steps;
CREATE TRIGGER workflow_steps_history_update
    AFTER UPDATE ON workflow_steps
    FOR EACH ROW
    WHEN (NEW.status <> OLD.status OR NEW.decision IS DISTINCT FROM OLD.decision
          OR NEW.attempt <> OLD.attempt OR NEW.failures <> OLD.failures)
    EXECUTE FUNCTION conductor_history_step();
