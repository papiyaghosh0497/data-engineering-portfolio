CREATE TABLE IF NOT EXISTS daily_document_counts (
    issuer_id       TEXT    NOT NULL,
    document_type   TEXT    NOT NULL,
    report_date     TEXT    NOT NULL,
    region          TEXT    NOT NULL,
    document_count  INTEGER NOT NULL CHECK (document_count >= 0),
    source_revision INTEGER NOT NULL CHECK (source_revision >= 1),
    PRIMARY KEY (issuer_id, document_type, report_date)
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id           INTEGER PRIMARY KEY,
    batch_file       TEXT    NOT NULL,
    source_sha256    TEXT    NOT NULL,
    recorded_at_utc  TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    received         INTEGER NOT NULL CHECK (received >= 0),
    input_duplicates INTEGER NOT NULL CHECK (input_duplicates >= 0),
    superseded       INTEGER NOT NULL CHECK (superseded >= 0),
    inserted         INTEGER NOT NULL CHECK (inserted >= 0),
    updated          INTEGER NOT NULL CHECK (updated >= 0),
    stale            INTEGER NOT NULL CHECK (stale >= 0),
    unchanged        INTEGER NOT NULL CHECK (unchanged >= 0),
    CHECK (received = input_duplicates + superseded + inserted + updated + stale + unchanged)
);

CREATE VIEW IF NOT EXISTS daily_region_totals AS
SELECT report_date,
       region,
       document_type,
       COUNT(DISTINCT issuer_id) AS issuer_count,
       SUM(document_count) AS total_documents
FROM daily_document_counts
GROUP BY report_date, region, document_type;
