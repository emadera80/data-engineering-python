CREATE TABLE IF NOT EXISTS audit.etl_job_log (
    job_id BIGSERIAL PRIMARY KEY,
    pipeline_name VARCHAR(150) NOT NULL,
    source_name VARCHAR(150),
    target_table VARCHAR(150),
    status VARCHAR(50) NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ended_at TIMESTAMPTZ,
    rows_read INTEGER DEFAULT 0,
    rows_inserted INTEGER DEFAULT 0,
    rows_updated INTEGER DEFAULT 0,
    rows_rejected INTEGER DEFAULT 0,
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS audit.etl_error_log (
    error_id BIGSERIAL PRIMARY KEY,
    job_id BIGINT,
    pipeline_name VARCHAR(150),
    source_name VARCHAR(150),
    record_identifier TEXT,
    error_type VARCHAR(100),
    error_message TEXT,
    raw_record JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS audit.file_load_log (
    file_id BIGSERIAL PRIMARY KEY,
    file_name VARCHAR(255) NOT NULL,
    file_path TEXT,
    source_name VARCHAR(150),
    load_status VARCHAR(50) NOT NULL,
    loaded_at TIMESTAMPTZ DEFAULT NOW(),
    row_count INTEGER DEFAULT 0,
    checksum TEXT
);

CREATE TABLE IF NOT EXISTS audit.dq_validation_results (
    validation_id BIGSERIAL PRIMARY KEY,
    pipeline_name VARCHAR(150) NOT NULL,
    rule_name VARCHAR(200) NOT NULL,
    rule_type VARCHAR(100) NOT NULL,
    table_name VARCHAR(200) NOT NULL,
    column_name VARCHAR(200),
    severity VARCHAR(50) NOT NULL,
    status VARCHAR(50) NOT NULL,
    rows_checked BIGINT DEFAULT 0,
    failed_rows BIGINT DEFAULT 0,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS audit.rejected_records (
    rejected_record_id BIGSERIAL PRIMARY KEY,
    pipeline_name VARCHAR(150) NOT NULL,
    source_table VARCHAR(200) NOT NULL,
    target_table VARCHAR(200),
    rejection_type VARCHAR(100) NOT NULL,
    rejection_reason TEXT NOT NULL,
    record_key TEXT,
    raw_record_json TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);