CREATE TABLE IF NOT EXISTS audit_log (
    event_id    UUID PRIMARY KEY,
    user_id     TEXT NOT NULL,
    action      TEXT NOT NULL CHECK (action IN ('login', 'view', 'purchase')),
    resource_id TEXT NOT NULL,
    meta        JSONB NOT NULL DEFAULT '{}',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_audit_log_user_id ON audit_log (user_id);
CREATE INDEX IF NOT EXISTS idx_audit_log_action ON audit_log (action);
CREATE INDEX IF NOT EXISTS idx_audit_log_created_at ON audit_log (created_at);
