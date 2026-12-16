CREATE TABLE shift_projection (
    shift_id       VARCHAR(32) PRIMARY KEY,
    employee_id    VARCHAR(32) NOT NULL,
    starts_at      TIMESTAMPTZ NOT NULL,
    ends_at        TIMESTAMPTZ NOT NULL,
    location_code  VARCHAR(16) NOT NULL,
    status         VARCHAR(16) NOT NULL,
    cancel_reason  VARCHAR(32),
    source_version BIGINT      NOT NULL,
    synced_at      TIMESTAMPTZ NOT NULL
);

CREATE INDEX shift_projection_employee_idx ON shift_projection (employee_id, starts_at);

CREATE TABLE punch_record (
    punch_id    VARCHAR(64) PRIMARY KEY,
    employee_id VARCHAR(32) NOT NULL,
    punched_at  TIMESTAMPTZ NOT NULL,
    punch_type  VARCHAR(16) NOT NULL,
    device_id   VARCHAR(32),
    synced_at   TIMESTAMPTZ NOT NULL
);

CREATE INDEX punch_record_employee_idx ON punch_record (employee_id, punched_at);

-- Retention deletes by age.
CREATE INDEX processed_event_processed_at_idx ON processed_event (processed_at);
