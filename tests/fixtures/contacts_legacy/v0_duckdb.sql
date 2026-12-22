-- FROZEN snapshot of the DuckDB contacts schema before migrations existed (version 0).
-- Used by tests/test_contacts_db_maintenance.py. Never edit.
CREATE SEQUENCE IF NOT EXISTS change_history_id_seq START 1;
CREATE SEQUENCE IF NOT EXISTS quarantine_log_id_seq START 1;

CREATE TABLE IF NOT EXISTS meta (
    key VARCHAR PRIMARY KEY,
    value VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS runs (
    run_id VARCHAR PRIMARY KEY,
    template_name VARCHAR NOT NULL,
    started_at_utc VARCHAR NOT NULL,
    finished_at_utc VARCHAR,
    status VARCHAR NOT NULL CHECK (
        status IN ('running', 'success', 'aborted_gate', 'dry_run', 'failed')
    ),
    companies_total INTEGER NOT NULL DEFAULT 0,
    companies_fetched INTEGER NOT NULL DEFAULT 0,
    companies_failed INTEGER NOT NULL DEFAULT 0,
    contacts_clean INTEGER NOT NULL DEFAULT 0,
    rows_new INTEGER NOT NULL DEFAULT 0,
    rows_updated INTEGER NOT NULL DEFAULT 0,
    rows_unchanged INTEGER NOT NULL DEFAULT 0,
    rows_quarantined INTEGER NOT NULL DEFAULT 0,
    rows_delisted INTEGER NOT NULL DEFAULT 0,
    gate_reason VARCHAR,
    config_json VARCHAR NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS companies (
    domain VARCHAR PRIMARY KEY,
    company_name VARCHAR NOT NULL,
    website_url VARCHAR NOT NULL,
    source_url VARCHAR NOT NULL,
    crawl_status VARCHAR NOT NULL CHECK (crawl_status IN ('fetched', 'partial', 'failed')),
    pages_fetched INTEGER NOT NULL DEFAULT 0,
    it_label VARCHAR NOT NULL,
    it_score INTEGER NOT NULL DEFAULT 0,
    it_evidence_json VARCHAR NOT NULL DEFAULT '[]',
    primary_email VARCHAR,
    primary_phone VARCHAR,
    email_count INTEGER NOT NULL DEFAULT 0,
    phone_count INTEGER NOT NULL DEFAULT 0,
    row_hash VARCHAR NOT NULL,
    first_seen_at_utc VARCHAR NOT NULL,
    last_seen_at_utc VARCHAR NOT NULL,
    last_run_id VARCHAR,
    miss_count INTEGER NOT NULL DEFAULT 0,
    is_active INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
    updated_at_utc VARCHAR NOT NULL
    -- No FK on last_run_id: DuckDB 2.x rejects UPDATE of a foreign-key column on a
    -- table that is itself referenced by a foreign key (contacts.company_domain),
    -- which would break every re-upsert of a company with existing contacts.
);

CREATE TABLE IF NOT EXISTS contacts (
    canonical_id VARCHAR PRIMARY KEY,
    company_domain VARCHAR NOT NULL,
    company_name VARCHAR NOT NULL,
    website_url VARCHAR NOT NULL,
    source_url VARCHAR NOT NULL,
    contact_type VARCHAR NOT NULL CHECK (contact_type IN ('email', 'phone')),
    contact_value VARCHAR NOT NULL,
    is_primary INTEGER NOT NULL CHECK (is_primary IN (0, 1)),
    confidence DOUBLE NOT NULL,
    methods_json VARCHAR NOT NULL,
    sources_json VARCHAR NOT NULL,
    context VARCHAR,
    it_label VARCHAR NOT NULL,
    it_score INTEGER NOT NULL DEFAULT 0,
    it_evidence_json VARCHAR NOT NULL DEFAULT '[]',
    fetched_at_utc VARCHAR NOT NULL,
    row_hash VARCHAR NOT NULL,
    change_status VARCHAR NOT NULL CHECK (
        change_status IN ('NEW', 'UPDATED', 'UNCHANGED', 'DELISTED')
    ),
    first_seen_at_utc VARCHAR NOT NULL,
    last_seen_at_utc VARCHAR NOT NULL,
    last_run_id VARCHAR,
    miss_count INTEGER NOT NULL DEFAULT 0,
    is_active INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
    updated_at_utc VARCHAR NOT NULL,
    FOREIGN KEY (company_domain) REFERENCES companies(domain),
    FOREIGN KEY (last_run_id) REFERENCES runs(run_id)
);

CREATE INDEX IF NOT EXISTS idx_contacts_domain ON contacts(company_domain, is_active);

CREATE TABLE IF NOT EXISTS change_history (
    id BIGINT PRIMARY KEY DEFAULT nextval('change_history_id_seq'),
    canonical_id VARCHAR NOT NULL,
    company_domain VARCHAR NOT NULL,
    run_id VARCHAR,
    change_type VARCHAR NOT NULL,
    field_name VARCHAR NOT NULL,
    old_value VARCHAR,
    new_value VARCHAR,
    detected_at_utc VARCHAR NOT NULL,
    FOREIGN KEY (run_id) REFERENCES runs(run_id)
);

CREATE INDEX IF NOT EXISTS idx_contact_history_run ON change_history(run_id);

CREATE TABLE IF NOT EXISTS quarantine_log (
    id BIGINT PRIMARY KEY DEFAULT nextval('quarantine_log_id_seq'),
    run_id VARCHAR NOT NULL,
    source_url VARCHAR,
    error_reason VARCHAR NOT NULL,
    raw_payload VARCHAR NOT NULL,
    logged_at_utc VARCHAR NOT NULL,
    FOREIGN KEY (run_id) REFERENCES runs(run_id)
);

CREATE TABLE IF NOT EXISTS dead_letter_queue (
    url_hash VARCHAR PRIMARY KEY,
    url VARCHAR NOT NULL,
    http_status INTEGER,
    error_message VARCHAR NOT NULL,
    failed_at_utc VARCHAR NOT NULL,
    run_id VARCHAR,
    FOREIGN KEY (run_id) REFERENCES runs(run_id)
);
