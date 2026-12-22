-- Time travel: what a run looked like at any moment, and new runs that
-- branch off from old ones. docs/adr/0006-time-travel.md has the reasons.
--
-- Triggers write the history, in the transaction that makes the change. So
-- it can't disagree with the tables, and no code that writes to them, now or
-- later, can forget it.
--
-- An entry says what the changed thing is like now, not what it was before:
-- the last entry about a step or a task is its state, which is what makes
-- replaying them simple. What never changes, such as the outputs of a step
-- that completed, isn't copied: the step or task an entry names has it.
--
-- There is no foreign key to workflows: checking it would lock the run's row
-- for every task that starts or ends, and the leader holds that row while it
-- advances the run. A trigger deletes a run's history with the run instead.
CREATE TABLE IF NOT EXISTS workflow_history (
    workflow_id UUID NOT NULL,
    id BIGINT GENERATED ALWAYS AS IDENTITY,  -- numbers all runs' entries, so one run's have gaps
    at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    event TEXT NOT NULL,                     -- run.*, step.*, item.*, task.*, agent.* or signal.received
    status TEXT,                             -- of the run, step, item, task or agent, from now on
    step_id UUID,
    item_index INT,
    task_id UUID,
    compensation_task_id UUID,
    agent_run_id UUID,
    attempt INT,
    worker_id BIGINT,
    error TEXT,                              -- the start of it; the task has it all
    detail JSONB,                            -- what only some events have: see history.Detail
    PRIMARY KEY (workflow_id, id)
);

-- Where a run came from. No foreign keys: a fork stands on its own, also
-- once the run it came from has been deleted.
ALTER TABLE workflows
    ADD COLUMN IF NOT EXISTS forked_from UUID,
    ADD COLUMN IF NOT EXISTS forked_at TEXT;           -- the step it starts anew from
CREATE INDEX IF NOT EXISTS idx_workflows_forked_from ON workflows (forked_from) WHERE forked_from IS NOT NULL;
-- The run whose work this step's result is, if not this one's.
ALTER TABLE workflow_steps ADD COLUMN IF NOT EXISTS inherited_from UUID;

-- --- Runs ---

CREATE OR REPLACE FUNCTION conductor_history_run() RETURNS trigger AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO workflow_history (workflow_id, event, status, detail)
        VALUES (NEW.id, 'run.started', NEW.status, CASE WHEN NEW.forked_from IS NOT NULL THEN
            jsonb_build_object('from', NEW.forked_from, 'from_step', NEW.forked_at) END);
        RETURN NULL;
    END IF;
    IF NEW.cancel_requested AND NOT OLD.cancel_requested THEN
        INSERT INTO workflow_history (workflow_id, event, status) VALUES (NEW.id, 'run.cancel_requested', OLD.status);
    END IF;
    IF NEW.status <> OLD.status THEN
        INSERT INTO workflow_history (workflow_id, event, status, error)
        VALUES (NEW.id, 'run.' || lower(NEW.status::text), NEW.status, left(NEW.error_message, 500));
    END IF;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS workflows_history_insert ON workflows;
CREATE TRIGGER workflows_history_insert
    AFTER INSERT ON workflows
    FOR EACH ROW EXECUTE FUNCTION conductor_history_run();
DROP TRIGGER IF EXISTS workflows_history_update ON workflows;
CREATE TRIGGER workflows_history_update
    AFTER UPDATE ON workflows
    FOR EACH ROW
    WHEN (NEW.status <> OLD.status OR NEW.cancel_requested <> OLD.cancel_requested)
    EXECUTE FUNCTION conductor_history_run();

CREATE OR REPLACE FUNCTION conductor_history_delete() RETURNS trigger AS $$
BEGIN
    DELETE FROM workflow_history h USING gone WHERE h.workflow_id = gone.id;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS workflows_history_delete ON workflows;
CREATE TRIGGER workflows_history_delete
    AFTER DELETE ON workflows
    REFERENCING OLD TABLE AS gone
    FOR EACH STATEMENT EXECUTE FUNCTION conductor_history_delete();

-- --- Steps ---
--
-- A step that is created PENDING has no entry: every step of a run is, and
-- its definition lists them.

-- What a step waits for, and how that was decided.
CREATE OR REPLACE FUNCTION conductor_wait_detail(s workflow_steps) RETURNS jsonb AS $$
    SELECT CASE WHEN s.wait_kind IS NOT NULL THEN jsonb_strip_nulls(jsonb_build_object(
        'wait', s.wait_kind, 'message', left(COALESCE(s.wait_message, s.wait_signal), 500), 'deadline', s.wait_deadline,
        'decision', s.decision, 'by', s.decided_by)) END
$$ LANGUAGE sql STABLE;

CREATE OR REPLACE FUNCTION conductor_history_step() RETURNS trigger AS $$
DECLARE
    what TEXT;
    more JSONB;
BEGIN
    IF TG_OP = 'INSERT' THEN
        what := 'inherited';
        more := COALESCE(conductor_wait_detail(NEW), '{}') || jsonb_build_object('from', NEW.inherited_from);
    ELSIF NEW.decision IS DISTINCT FROM OLD.decision THEN
        what := 'decided';
        more := conductor_wait_detail(NEW);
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
    INSERT INTO workflow_history (workflow_id, event, status, step_id, task_id, compensation_task_id, agent_run_id, error, detail)
    VALUES (NEW.workflow_id, 'step.' || what, NEW.status, NEW.id, NEW.task_id, NEW.compensation_task_id, NEW.agent_run_id,
            left(NEW.decision_error, 500), more);
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS workflow_steps_history_insert ON workflow_steps;
CREATE TRIGGER workflow_steps_history_insert
    AFTER INSERT ON workflow_steps
    FOR EACH ROW
    WHEN (NEW.status <> 'PENDING')
    EXECUTE FUNCTION conductor_history_step();
DROP TRIGGER IF EXISTS workflow_steps_history_update ON workflow_steps;
CREATE TRIGGER workflow_steps_history_update
    AFTER UPDATE ON workflow_steps
    FOR EACH ROW
    WHEN (NEW.status <> OLD.status OR NEW.decision IS DISTINCT FROM OLD.decision)
    EXECUTE FUNCTION conductor_history_step();

-- --- Items of steps with for_each ---
--
-- The list may have thousands, all PENDING at first: one entry has their number.

CREATE OR REPLACE FUNCTION conductor_history_items() RETURNS trigger AS $$
BEGIN
    INSERT INTO workflow_history (workflow_id, event, step_id, detail)
    SELECT workflow_id, 'step.fanned_out', step_id, jsonb_build_object('items', count(*))
    FROM added GROUP BY workflow_id, step_id;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS workflow_step_items_history_insert ON workflow_step_items;
CREATE TRIGGER workflow_step_items_history_insert
    AFTER INSERT ON workflow_step_items
    REFERENCING NEW TABLE AS added
    FOR EACH STATEMENT EXECUTE FUNCTION conductor_history_items();

CREATE OR REPLACE FUNCTION conductor_history_item() RETURNS trigger AS $$
BEGIN
    INSERT INTO workflow_history (workflow_id, event, status, step_id, item_index, task_id, compensation_task_id, agent_run_id, error)
    VALUES (NEW.workflow_id, 'item.' || CASE NEW.status WHEN 'RUNNING' THEN 'started' ELSE lower(NEW.status) END, NEW.status,
            NEW.step_id, NEW.item_index, NEW.task_id, NEW.compensation_task_id, NEW.agent_run_id, left(NEW.error_message, 500));
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS workflow_step_items_history_update ON workflow_step_items;
CREATE TRIGGER workflow_step_items_history_update
    AFTER UPDATE ON workflow_step_items
    FOR EACH ROW
    WHEN (NEW.status <> OLD.status)
    EXECUTE FUNCTION conductor_history_item();

-- --- Tasks ---
--
-- The hot path. These are triggers per row with a condition, and not per
-- statement, which would be fewer calls for a batch: a statement's trigger
-- collects the rows of every task that changes, also of the plain ones that
-- have no history. For those, this costs one look at workflow_id.

CREATE OR REPLACE FUNCTION conductor_history_task() RETURNS trigger AS $$
DECLARE
    what TEXT;
    worker BIGINT;
    more JSONB;
BEGIN
    IF TG_OP = 'INSERT' THEN
        what := 'queued';
    ELSIF NEW.status <> 'QUEUED' AND NEW.status <> OLD.status THEN
        what := lower(NEW.status::text);
        worker := NEW.worker_id;
    ELSIF NEW.status = 'QUEUED' AND NEW.attempt > OLD.attempt THEN
        what := 'picked';
    ELSIF NEW.status = 'QUEUED' AND NEW.retry_count > OLD.retry_count THEN
        what := 'retrying';
        worker := OLD.worker_id;
        more := jsonb_build_object('due', NEW.scheduled_at AT TIME ZONE 'UTC');
    ELSIF NEW.status = 'QUEUED' AND NEW.picked_at IS NULL AND OLD.picked_at IS NOT NULL THEN
        what := 'requeued';
    ELSIF NEW.cancel_requested AND NOT OLD.cancel_requested THEN
        what := 'cancel_requested';
    ELSE
        RETURN NULL;
    END IF;
    INSERT INTO workflow_history (workflow_id, event, status, task_id, agent_run_id, attempt, worker_id, error, detail)
    VALUES (NEW.workflow_id, 'task.' || what, NEW.status, NEW.id, NEW.agent_run_id, NEW.attempt, worker,
            left(NEW.error_message, 500), more);
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS tasks_history_insert ON tasks;
CREATE TRIGGER tasks_history_insert
    AFTER INSERT ON tasks
    FOR EACH ROW
    WHEN (NEW.workflow_id IS NOT NULL)
    EXECUTE FUNCTION conductor_history_task();
DROP TRIGGER IF EXISTS tasks_history_update ON tasks;
CREATE TRIGGER tasks_history_update
    AFTER UPDATE ON tasks
    FOR EACH ROW
    WHEN (NEW.workflow_id IS NOT NULL
          AND (NEW.status <> OLD.status OR NEW.attempt <> OLD.attempt OR NEW.picked_at IS DISTINCT FROM OLD.picked_at
               OR NEW.cancel_requested <> OLD.cancel_requested))
    EXECUTE FUNCTION conductor_history_task();

-- --- Agents ---

CREATE OR REPLACE FUNCTION conductor_history_agent() RETURNS trigger AS $$
DECLARE
    what TEXT := 'turn';
BEGIN
    IF TG_OP = 'INSERT' THEN
        what := 'started';
    ELSIF NEW.status <> OLD.status THEN
        what := lower(NEW.status);
    END IF;
    INSERT INTO workflow_history (workflow_id, event, status, step_id, agent_run_id, error, detail)
    VALUES (NEW.workflow_id, 'agent.' || what, NEW.status, NEW.step_id, NEW.id, left(NEW.error_message, 500),
            jsonb_build_object('turn', NEW.turn, 'phase', NEW.phase, 'tool_calls', NEW.tool_calls));
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS agent_runs_history_insert ON agent_runs;
CREATE TRIGGER agent_runs_history_insert
    AFTER INSERT ON agent_runs
    FOR EACH ROW EXECUTE FUNCTION conductor_history_agent();
DROP TRIGGER IF EXISTS agent_runs_history_update ON agent_runs;
CREATE TRIGGER agent_runs_history_update
    AFTER UPDATE ON agent_runs
    FOR EACH ROW
    WHEN (NEW.status <> OLD.status OR NEW.turn <> OLD.turn OR NEW.phase <> OLD.phase)
    EXECUTE FUNCTION conductor_history_agent();

-- --- Signals ---

CREATE OR REPLACE FUNCTION conductor_history_signal() RETURNS trigger AS $$
BEGIN
    INSERT INTO workflow_history (workflow_id, event, detail)
    VALUES (NEW.workflow_id, 'signal.received', jsonb_strip_nulls(jsonb_build_object('signal', NEW.name, 'by', NEW.sent_by)));
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS workflow_signals_history ON workflow_signals;
CREATE TRIGGER workflow_signals_history
    AFTER INSERT ON workflow_signals
    FOR EACH ROW EXECUTE FUNCTION conductor_history_signal();

-- --- Append only ---

CREATE OR REPLACE FUNCTION conductor_history_append_only() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'workflow_history is append-only';
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS workflow_history_append_only ON workflow_history;
CREATE TRIGGER workflow_history_append_only
    BEFORE UPDATE ON workflow_history
    FOR EACH ROW EXECUTE FUNCTION conductor_history_append_only();

-- --- Runs that are going on right now ---
--
-- Finished runs have no history, and never will. For one that is still going
-- the entries to come would make no sense without a start, so theirs is the
-- state they are in now. Nothing changes in between: creating the triggers
-- has locked the tables against writes until this transaction ends.
INSERT INTO workflow_history (workflow_id, event, status, error)
SELECT id, 'run.recorded', status, left(error_message, 500) FROM workflows
WHERE status IN ('RUNNING', 'COMPENSATING') ORDER BY created_at, id;

INSERT INTO workflow_history (workflow_id, event, step_id, detail)
SELECT i.workflow_id, 'step.fanned_out', i.step_id, jsonb_build_object('items', count(*))
FROM workflow_step_items i JOIN workflows w ON w.id = i.workflow_id
WHERE w.status IN ('RUNNING', 'COMPENSATING') GROUP BY i.workflow_id, i.step_id ORDER BY i.workflow_id, i.step_id;

INSERT INTO workflow_history (workflow_id, event, status, step_id, task_id, compensation_task_id, agent_run_id, error, detail)
SELECT s.workflow_id, 'step.recorded', s.status, s.id, s.task_id, s.compensation_task_id, s.agent_run_id,
       left(s.decision_error, 500), conductor_wait_detail(s)
FROM workflow_steps s JOIN workflows w ON w.id = s.workflow_id
WHERE w.status IN ('RUNNING', 'COMPENSATING') AND s.status <> 'PENDING' ORDER BY s.workflow_id, s.step_number;

INSERT INTO workflow_history (workflow_id, event, status, step_id, item_index, task_id, compensation_task_id, agent_run_id, error)
SELECT i.workflow_id, 'item.recorded', i.status, i.step_id, i.item_index, i.task_id, i.compensation_task_id, i.agent_run_id,
       left(i.error_message, 500)
FROM workflow_step_items i JOIN workflows w ON w.id = i.workflow_id
WHERE w.status IN ('RUNNING', 'COMPENSATING') AND i.status <> 'PENDING' ORDER BY i.workflow_id, i.step_id, i.item_index;

INSERT INTO workflow_history (workflow_id, event, status, step_id, agent_run_id, error, detail)
SELECT a.workflow_id, 'agent.recorded', a.status, a.step_id, a.id, left(a.error_message, 500),
       jsonb_build_object('turn', a.turn, 'phase', a.phase, 'tool_calls', a.tool_calls)
FROM agent_runs a JOIN workflows w ON w.id = a.workflow_id
WHERE w.status IN ('RUNNING', 'COMPENSATING') ORDER BY a.created_at, a.id;

INSERT INTO workflow_history (workflow_id, event, status, task_id, agent_run_id, attempt, worker_id, error)
SELECT t.workflow_id, 'task.recorded', t.status, t.id, t.agent_run_id, t.attempt, t.worker_id, left(t.error_message, 500)
FROM tasks t JOIN workflows w ON w.id = t.workflow_id
WHERE w.status IN ('RUNNING', 'COMPENSATING') ORDER BY t.created_at, t.id;
