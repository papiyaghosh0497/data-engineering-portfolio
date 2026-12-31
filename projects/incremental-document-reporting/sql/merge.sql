INSERT INTO daily_document_counts (
    issuer_id, document_type, report_date, region, document_count, source_revision
)
SELECT issuer_id, document_type, report_date, region, document_count, source_revision
FROM latest_staged_counts
-- SQLite uses this WHERE to distinguish the UPSERT from a SELECT join condition.
WHERE 1
ON CONFLICT (issuer_id, document_type, report_date) DO UPDATE SET
    region = excluded.region,
    document_count = excluded.document_count,
    source_revision = excluded.source_revision
WHERE excluded.source_revision > daily_document_counts.source_revision;
