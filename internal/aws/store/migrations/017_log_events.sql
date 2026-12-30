-- CloudWatch Logs events, one row each. Group and stream metadata stays in
-- jc_resources.
CREATE TABLE IF NOT EXISTS jc_log_events (
    seq          BIGSERIAL PRIMARY KEY,
    log_group    TEXT   NOT NULL,
    -- "C" so that ordering matches the emulator's byte-wise name order.
    log_stream   TEXT   COLLATE "C" NOT NULL,
    ts           BIGINT NOT NULL,
    ingestion_ts BIGINT NOT NULL,
    message      BYTEA  NOT NULL
);
CREATE INDEX IF NOT EXISTS jc_log_events_stream ON jc_log_events (log_group, log_stream, seq);
CREATE INDEX IF NOT EXISTS jc_log_events_time ON jc_log_events (log_group, ts, log_stream, seq);
