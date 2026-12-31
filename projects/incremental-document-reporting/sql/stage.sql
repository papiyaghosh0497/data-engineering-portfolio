CREATE TEMP TABLE staged_counts (
    issuer_id       TEXT    NOT NULL,
    document_type   TEXT    NOT NULL,
    report_date     TEXT    NOT NULL,
    region          TEXT    NOT NULL,
    document_count  INTEGER NOT NULL,
    source_revision INTEGER NOT NULL,
    PRIMARY KEY (issuer_id, document_type, report_date, source_revision)
);

CREATE TEMP VIEW latest_staged_counts AS
WITH ranked_counts AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY issuer_id, document_type, report_date
               ORDER BY source_revision DESC
           ) AS priority
    FROM staged_counts
)
SELECT issuer_id, document_type, report_date, region, document_count, source_revision
FROM ranked_counts
WHERE priority = 1;
