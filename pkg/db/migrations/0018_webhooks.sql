-- Webhooks: another service's events start workflow runs.
CREATE TABLE IF NOT EXISTS webhooks (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    namespace TEXT NOT NULL REFERENCES namespaces(name) ON DELETE CASCADE,
    name TEXT NOT NULL,
    provider TEXT NOT NULL,                 -- how the sender signs: github, stripe or standard
    secret TEXT NOT NULL,                   -- as it is: checking a signature needs it
    workflow TEXT NOT NULL,
    version INT NOT NULL DEFAULT 0,         -- 0 = the latest when the event arrives
    input JSONB NOT NULL DEFAULT '{}',      -- the run's input, with ${{ event.* }} expressions
    events JSONB NOT NULL DEFAULT '[]',     -- types that start a run; none means all
    match JSONB NOT NULL DEFAULT '{}',      -- payload field -> the value it must have
    enabled BOOLEAN NOT NULL DEFAULT true,
    last_rejected_at TIMESTAMPTZ,           -- when a request last failed the signature check
    last_rejection TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (namespace, name)
);

-- Events received: the API stores one before it answers the sender, and the
-- leader starts its run. So an event that arrives while no coordinator is up
-- is late, not lost, and one that is delivered twice starts one run.
CREATE TABLE IF NOT EXISTS webhook_deliveries (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    webhook_id UUID NOT NULL REFERENCES webhooks(id) ON DELETE CASCADE,
    delivery_id TEXT NOT NULL,              -- the sender's ID for it
    event TEXT NOT NULL,
    status TEXT NOT NULL,                   -- PENDING, STARTED, FAILED or IGNORED
    reason TEXT,                            -- why it failed or was ignored
    payload BYTEA NOT NULL,
    workflow_id UUID,                       -- no foreign key: the run may be deleted first
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (webhook_id, delivery_id)
);
CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_pending ON webhook_deliveries (received_at) WHERE status = 'PENDING';
CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_recent ON webhook_deliveries (webhook_id, received_at DESC);

CREATE OR REPLACE FUNCTION conductor_notify_webhooks() RETURNS trigger AS $$
BEGIN
    PERFORM pg_notify('conductor_webhooks', '');
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS webhook_deliveries_notify ON webhook_deliveries;
CREATE TRIGGER webhook_deliveries_notify
    AFTER INSERT OR UPDATE ON webhook_deliveries
    FOR EACH ROW
    WHEN (NEW.status = 'PENDING')
    EXECUTE FUNCTION conductor_notify_webhooks();
