-- Owned by the legacy job. Lives in the HR source database, as such jobs often do.
CREATE TABLE IF NOT EXISTS legacy_sync_watermark (
    job_name    VARCHAR(64) PRIMARY KEY,
    last_run_to TIMESTAMPTZ NOT NULL
);
