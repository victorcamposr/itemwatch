CREATE TABLE IF NOT EXISTS alerts (
  id              BIGINT       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  dedup_key       VARCHAR(64)  NOT NULL,
  rule            VARCHAR(32)  NOT NULL,
  severity        SMALLINT     NOT NULL,
  title           VARCHAR(255) NOT NULL,
  details         TEXT         NOT NULL,
  player_id       BIGINT       NOT NULL DEFAULT 0,
  player_name     VARCHAR(64)  NOT NULL DEFAULT '',
  item_hash       VARCHAR(16)  NOT NULL DEFAULT '',
  origin          VARCHAR(255) NOT NULL DEFAULT '',
  occurrences     BIGINT       NOT NULL DEFAULT 1 CHECK (occurrences >= 0),
  status          VARCHAR(16)  NOT NULL DEFAULT 'open',
  generation      INTEGER      NOT NULL DEFAULT 0 CHECK (generation >= 0),
  first_seen      TIMESTAMPTZ  NOT NULL,
  last_seen       TIMESTAMPTZ  NOT NULL,
  resolved_at     TIMESTAMPTZ  NULL,
  resolved_by     VARCHAR(64)  NOT NULL DEFAULT '',
  resolution_note VARCHAR(500) NOT NULL DEFAULT '',
  published_at    TIMESTAMPTZ  NULL,
  created_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
  CONSTRAINT uq_alerts_dedup UNIQUE (dedup_key)
);

CREATE INDEX IF NOT EXISTS idx_alerts_status ON alerts (status, severity, id);

-- Only the rows the recovery loop looks for; it stays small as alerts age.
CREATE INDEX IF NOT EXISTS idx_alerts_unpublished ON alerts (id) WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS checkpoints (
  name       VARCHAR(32) NOT NULL PRIMARY KEY,
  cursor_id  BIGINT      NOT NULL CHECK (cursor_id >= 0),
  rule_state TEXT        NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL
);
