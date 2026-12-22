-- Deleting old finished work (CONDUCTOR_RETENTION). Old runs are found by
-- when they finished; old tasks through idx_tasks_scheduled_at, so the hot
-- tasks table needs no further index.
CREATE INDEX IF NOT EXISTS idx_workflows_finished ON workflows (updated_at)
    WHERE status NOT IN ('RUNNING', 'COMPENSATING');

-- Postgres looks up every reference to a deleted row, so each foreign key
-- needs an index or a delete scans the whole referencing table.
CREATE INDEX IF NOT EXISTS idx_workflow_steps_agent_run ON workflow_steps (agent_run_id) WHERE agent_run_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_workflow_signals_workflow ON workflow_signals (workflow_id);
CREATE INDEX IF NOT EXISTS idx_workflow_signals_consumed_by ON workflow_signals (consumed_by) WHERE consumed_by IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_agent_runs_workflow ON agent_runs (workflow_id);
CREATE INDEX IF NOT EXISTS idx_agent_runs_step ON agent_runs (step_id);
