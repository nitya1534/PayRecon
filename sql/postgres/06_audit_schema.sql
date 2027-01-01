BEGIN;
CREATE SCHEMA IF NOT EXISTS audit;

-- One row per pipeline execution
CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id         UUID PRIMARY KEY,
    pipeline_name  VARCHAR(100) NOT NULL,
    batch_id       UUID NOT NULL,
    status         VARCHAR(20) NOT NULL DEFAULT 'RUNNING'
                   CHECK (status IN ('RUNNING','SUCCESS','FAILED')),
    started_at     TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at    TIMESTAMPTZ,
    rows_read      BIGINT NOT NULL DEFAULT 0 CHECK (rows_read >= 0),
    rows_written   BIGINT NOT NULL DEFAULT 0 CHECK (rows_written >= 0),
    rows_rejected  BIGINT NOT NULL DEFAULT 0 CHECK (rows_rejected >= 0),
    error_message  TEXT,
    CHECK ((status = 'RUNNING') = (finished_at IS NULL))
);

-- Last successfully processed position per source
CREATE TABLE IF NOT EXISTS audit.watermarks (
    pipeline_name     VARCHAR(100) NOT NULL,
    source_name       VARCHAR(100) NOT NULL,
    last_updated_at   TIMESTAMPTZ NOT NULL,
    last_record_id    VARCHAR(150) NOT NULL,
    last_run_id       UUID NOT NULL REFERENCES audit.pipeline_runs(run_id),
    PRIMARY KEY (pipeline_name, source_name)
);

-- Recovery attempts and retry tracking
CREATE TABLE IF NOT EXISTS audit.recovery_log (
    recovery_id     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id          UUID NOT NULL REFERENCES audit.pipeline_runs(run_id),
    transaction_id  VARCHAR(50),
    source_name     VARCHAR(100) NOT NULL,
    issue_code      VARCHAR(50) NOT NULL,
    action_taken    VARCHAR(100) NOT NULL,
    attempt_number  INTEGER NOT NULL CHECK (attempt_number > 0),
    outcome         VARCHAR(20) NOT NULL
                    CHECK (outcome IN ('RECOVERED','RETRY','FAILED')),
    details         JSONB,
    attempted_at    TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Every change in a transaction's reconciliation decision
CREATE TABLE IF NOT EXISTS audit.reconciliation_history (
    history_id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id          UUID NOT NULL REFERENCES audit.pipeline_runs(run_id),
    transaction_id  VARCHAR(50) NOT NULL,
    old_status      VARCHAR(50)
                    REFERENCES gold.dim_reconciliation_status(status_code),
    new_status      VARCHAR(50) NOT NULL
                    REFERENCES gold.dim_reconciliation_status(status_code),
    changed_at      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS idx_runs_status ON audit.pipeline_runs(status, started_at);
CREATE INDEX IF NOT EXISTS idx_recovery_txn ON audit.recovery_log(transaction_id);
CREATE INDEX IF NOT EXISTS idx_history_txn ON audit.reconciliation_history(transaction_id, changed_at);

COMMIT;
