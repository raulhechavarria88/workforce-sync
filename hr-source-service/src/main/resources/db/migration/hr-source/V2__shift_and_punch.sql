CREATE TABLE shift (
    shift_id      VARCHAR(32) PRIMARY KEY,
    employee_id   VARCHAR(32) NOT NULL REFERENCES employee (employee_id),
    starts_at     TIMESTAMPTZ NOT NULL,
    ends_at       TIMESTAMPTZ NOT NULL,
    location_code VARCHAR(16) NOT NULL,
    status        VARCHAR(16) NOT NULL,
    cancel_reason VARCHAR(32),
    version       BIGINT      NOT NULL DEFAULT 0,
    CONSTRAINT shift_window_chk CHECK (ends_at > starts_at)
);

CREATE INDEX shift_employee_start_idx ON shift (employee_id, starts_at) WHERE status = 'SCHEDULED';

CREATE TABLE punch (
    punch_id    VARCHAR(64) PRIMARY KEY,
    employee_id VARCHAR(32) NOT NULL REFERENCES employee (employee_id),
    punched_at  TIMESTAMPTZ NOT NULL,
    punch_type  VARCHAR(16) NOT NULL,
    device_id   VARCHAR(32),
    received_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX punch_employee_time_idx ON punch (employee_id, punched_at);
