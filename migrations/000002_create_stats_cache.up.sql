CREATE TABLE IF NOT EXISTS stats_cache (
    id           BIGSERIAL PRIMARY KEY,
    user_id      TEXT NOT NULL,
    action       TEXT NOT NULL,
    count        INTEGER NOT NULL DEFAULT 0,
    window_start TIMESTAMPTZ NOT NULL,
    window_end   TIMESTAMPTZ NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (user_id, action, window_start, window_end)
);

CREATE INDEX IF NOT EXISTS idx_stats_cache_user_window ON stats_cache (user_id, window_start, window_end);
