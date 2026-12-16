CREATE TABLE employee_projection (
    employee_id     VARCHAR(32) PRIMARY KEY,
    first_name      VARCHAR(100) NOT NULL,
    last_name       VARCHAR(100) NOT NULL,
    department_code VARCHAR(16)  NOT NULL,
    job_code        VARCHAR(16)  NOT NULL,
    status          VARCHAR(16)  NOT NULL,
    source_version  BIGINT       NOT NULL,
    synced_at       TIMESTAMPTZ  NOT NULL
);

-- One row per applied event. Primary key = the dedup check.
CREATE TABLE processed_event (
    event_id      UUID         NOT NULL,
    consumer_name VARCHAR(64)  NOT NULL,
    processed_at  TIMESTAMPTZ  NOT NULL,
    PRIMARY KEY (event_id, consumer_name)
);
