CREATE TABLE IF NOT EXISTS jobs (
  id          bigserial PRIMARY KEY,
  queue       text NOT NULL DEFAULT 'default',
  task        text NOT NULL,
  spec        jsonb NOT NULL,
  submit_key  text UNIQUE,                       -- makes submitting the same job twice harmless
  state       text NOT NULL DEFAULT 'queued'
              CHECK (state IN ('queued','running','done','failed','unknown')),
  reason      text NOT NULL DEFAULT '',
  result      text NOT NULL DEFAULT '',
  epoch       int  NOT NULL DEFAULT 0,           -- grows by one with every owner: the fencing number
  lives       int  NOT NULL DEFAULT 9,           -- owners allowed before we give up
  worker      text NOT NULL DEFAULT '',
  lease_until timestamptz,
  created_at  timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz
);
CREATE INDEX IF NOT EXISTS jobs_open ON jobs (queue, id) WHERE state IN ('queued','running');

-- One row per action. state 'intent' means: we wrote down what we are about to do.
CREATE TABLE IF NOT EXISTS steps (
  job_id        bigint NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  seq           int    NOT NULL,
  epoch         int    NOT NULL,                 -- who wrote the intent
  tool          text   NOT NULL,
  kind          text   NOT NULL,
  request       jsonb  NOT NULL,                 -- the exact request; a retry sends this, never a new one
  key           text   NOT NULL,                 -- random, made once per step
  state         text   NOT NULL DEFAULT 'intent' CHECK (state IN ('intent','done')),
  sends         int    NOT NULL DEFAULT 0,       -- 0 = certainly never sent
  first_sent_at timestamptz,
  sent_at       timestamptz,
  result        text   NOT NULL DEFAULT '',
  is_error      boolean NOT NULL DEFAULT false,
  started_at    timestamptz NOT NULL DEFAULT now(),
  finished_at   timestamptz,
  PRIMARY KEY (job_id, seq)
);

-- The newest copy of the job's files, saved in the same transaction as the step that changed them.
CREATE TABLE IF NOT EXISTS checkpoints (
  job_id bigint PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
  seq    int   NOT NULL,
  tree   bytea NOT NULL
);

-- Who owned the job, and since when.
CREATE TABLE IF NOT EXISTS attempts (
  job_id     bigint NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  epoch      int    NOT NULL,
  worker     text   NOT NULL,
  claimed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (job_id, epoch)
);
