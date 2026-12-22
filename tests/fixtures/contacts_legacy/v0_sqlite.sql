-- FROZEN snapshot of the SQLite contacts schema before migrations existed (version 0).
-- Used by tests/test_contacts_db_maintenance.py. Never edit.
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    template_name TEXT NOT NULL,
    started_at_utc TEXT NOT NULL,
    finished_at_utc TEXT,
    status TEXT NOT NULL CHECK (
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
    gate_reason TEXT,
    config_json TEXT NOT NULL DEFAULT '{}'
) STRICT;

CREATE TABLE IF NOT EXISTS companies (
    domain TEXT PRIMARY KEY,
    company_name TEXT NOT NULL,
    website_url TEXT NOT NULL,
    source_url TEXT NOT NULL,
    crawl_status TEXT NOT NULL CHECK (crawl_status IN ('fetched', 'partial', 'failed')),
    pages_fetched INTEGER NOT NULL DEFAULT 0,
    it_label TEXT NOT NULL,
    it_score INTEGER NOT NULL DEFAULT 0,
    it_evidence_json TEXT NOT NULL DEFAULT '[]',
    primary_email TEXT,
    primary_phone TEXT,
    email_count INTEGER NOT NULL DEFAULT 0,
    phone_count INTEGER NOT NULL DEFAULT 0,
    row_hash TEXT NOT NULL,
    first_seen_at_utc TEXT NOT NULL,
    last_seen_at_utc TEXT NOT NULL,
    last_run_id TEXT,
    miss_count INTEGER NOT NULL DEFAULT 0,
    is_active INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
    updated_at_utc TEXT NOT NULL,
    FOREIGN KEY (last_run_id) REFERENCES runs(run_id)
) STRICT;

CREATE TABLE IF NOT EXISTS contacts (
    canonical_id TEXT PRIMARY KEY,
    company_domain TEXT NOT NULL,
    company_name TEXT NOT NULL,
    website_url TEXT NOT NULL,
    source_url TEXT NOT NULL,
    contact_type TEXT NOT NULL CHECK (contact_type IN ('email', 'phone')),
    contact_value TEXT NOT NULL,
    is_primary INTEGER NOT NULL CHECK (is_primary IN (0, 1)),
    confidence REAL NOT NULL,
    methods_json TEXT NOT NULL,
    sources_json TEXT NOT NULL,
    context TEXT,
    it_label TEXT NOT NULL,
    it_score INTEGER NOT NULL DEFAULT 0,
    it_evidence_json TEXT NOT NULL DEFAULT '[]',
    fetched_at_utc TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    change_status TEXT NOT NULL CHECK (
        change_status IN ('NEW', 'UPDATED', 'UNCHANGED', 'DELISTED')
    ),
    first_seen_at_utc TEXT NOT NULL,
    last_seen_at_utc TEXT NOT NULL,
    last_run_id TEXT,
    miss_count INTEGER NOT NULL DEFAULT 0,
    is_active INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
    updated_at_utc TEXT NOT NULL,
    FOREIGN KEY (company_domain) REFERENCES companies(domain),
    FOREIGN KEY (last_run_id) REFERENCES runs(run_id)
) STRICT;

CREATE INDEX IF NOT EXISTS idx_contacts_domain ON contacts(company_domain, is_active);

CREATE TABLE IF NOT EXISTS change_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    canonical_id TEXT NOT NULL,
    company_domain TEXT NOT NULL,
    run_id TEXT,
    change_type TEXT NOT NULL,
    field_name TEXT NOT NULL,
    old_value TEXT,
    new_value TEXT,
    detected_at_utc TEXT NOT NULL,
    FOREIGN KEY (run_id) REFERENCES runs(run_id)
) STRICT;

CREATE INDEX IF NOT EXISTS idx_contact_history_run ON change_history(run_id);

CREATE TABLE IF NOT EXISTS quarantine_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    source_url TEXT,
    error_reason TEXT NOT NULL,
    raw_payload TEXT NOT NULL,
    logged_at_utc TEXT NOT NULL,
    FOREIGN KEY (run_id) REFERENCES runs(run_id)
) STRICT;

CREATE TABLE IF NOT EXISTS dead_letter_queue (
    url_hash TEXT PRIMARY KEY,
    url TEXT NOT NULL,
    http_status INTEGER,
    error_message TEXT NOT NULL,
    failed_at_utc TEXT NOT NULL,
    run_id TEXT,
    FOREIGN KEY (run_id) REFERENCES runs(run_id)
) STRICT;
