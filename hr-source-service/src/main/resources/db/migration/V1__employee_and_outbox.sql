CREATE TABLE employee (
    employee_id      VARCHAR(32) PRIMARY KEY,
    first_name       VARCHAR(100) NOT NULL,
    last_name        VARCHAR(100) NOT NULL,
    email            VARCHAR(255),
    department_code  VARCHAR(16)  NOT NULL,
    job_code         VARCHAR(16)  NOT NULL,
    hire_date        DATE         NOT NULL,
    termination_date DATE,
    version          BIGINT       NOT NULL DEFAULT 0,
    updated_at       TIMESTAMPTZ  NOT NULL
);

-- The legacy batch job scans on this.
CREATE INDEX employee_updated_at_idx ON employee (updated_at);

CREATE TABLE outbox_event (
    event_id          UUID PRIMARY KEY,
    topic             VARCHAR(128) NOT NULL,
    aggregate_id      VARCHAR(64)  NOT NULL,
    aggregate_version BIGINT       NOT NULL,
    event_type        VARCHAR(64)  NOT NULL,
    payload           JSONB        NOT NULL,
    created_at        TIMESTAMPTZ  NOT NULL,
    published_at      TIMESTAMPTZ,
    attempts          INT          NOT NULL DEFAULT 0
);

-- Partial index: the relay only ever looks at unpublished rows.
CREATE INDEX outbox_unpublished_idx ON outbox_event (created_at) WHERE published_at IS NULL;
