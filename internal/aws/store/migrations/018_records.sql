-- Data that memory-backed services would otherwise hold: stream records,
-- execution histories, image manifests, metric datapoints and the like.
-- Definitions stay in jc_resources.
CREATE TABLE IF NOT EXISTS jc_records (
    kind  TEXT      NOT NULL,
    owner TEXT      COLLATE "C" NOT NULL,
    part  TEXT      COLLATE "C" NOT NULL,
    seq   BIGSERIAL,
    ts    BIGINT    NOT NULL,
    data  BYTEA     NOT NULL,
    PRIMARY KEY (kind, owner, part, seq)
);
CREATE INDEX IF NOT EXISTS jc_records_part ON jc_records (kind, part, seq);
