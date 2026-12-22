-- The items of steps with for_each: one row per element of the step's list,
-- written when the step starts. An item is run, retried and undone on its
-- own, so it has a step's columns.
CREATE TABLE IF NOT EXISTS workflow_step_items (
    step_id UUID NOT NULL REFERENCES workflow_steps(id),
    item_index INT NOT NULL,
    workflow_id UUID NOT NULL REFERENCES workflows(id),
    value JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING',
    task_id UUID REFERENCES tasks(id),
    compensation_task_id UUID REFERENCES tasks(id),
    agent_run_id UUID REFERENCES agent_runs(id),
    error_message TEXT,                      -- why it never got a task
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (step_id, item_index)
);

-- For deleting old runs: see 0016.
CREATE INDEX IF NOT EXISTS idx_step_items_workflow ON workflow_step_items (workflow_id);
CREATE INDEX IF NOT EXISTS idx_step_items_task ON workflow_step_items (task_id) WHERE task_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_step_items_compensation ON workflow_step_items (compensation_task_id) WHERE compensation_task_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_step_items_agent_run ON workflow_step_items (agent_run_id) WHERE agent_run_id IS NOT NULL;
