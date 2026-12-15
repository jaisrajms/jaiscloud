-- STS temporary session credentials and session metadata.
CREATE TABLE IF NOT EXISTS jc_sts_sessions (
    access_key_id TEXT        PRIMARY KEY,
    config        JSONB       NOT NULL DEFAULT '{}',
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
