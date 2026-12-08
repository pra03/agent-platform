DROP TABLE IF EXISTS tasks, events, runs CASCADE;
CREATE TABLE runs (
  id         UUID PRIMARY KEY,
  status     TEXT NOT NULL,
  input      JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE events (
  run_id     UUID NOT NULL REFERENCES runs(id),
  seq        BIGINT NOT NULL,
  type       TEXT NOT NULL,
  step_id    TEXT,
  payload    JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (run_id, seq)
);

CREATE TABLE tasks (
  id               UUID PRIMARY KEY,
  run_id           UUID NOT NULL REFERENCES runs(id),
  step_id          TEXT NOT NULL,
  status           TEXT NOT NULL,
  attempt          INT NOT NULL DEFAULT 1,
  idempotency_key  TEXT NOT NULL UNIQUE,
  visible_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  lease_owner      TEXT,
  lease_expires_at TIMESTAMPTZ
);

