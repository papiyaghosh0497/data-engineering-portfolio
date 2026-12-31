"""Load versioned daily document counts and expose reporting and audit queries."""

import argparse
from contextlib import closing
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory
from typing import NamedTuple

PROJECT = Path(__file__).resolve().parent
SCHEMA_SQL = (PROJECT / "sql" / "schema.sql").read_text(encoding="utf-8")
STAGE_SQL = (PROJECT / "sql" / "stage.sql").read_text(encoding="utf-8")
MERGE_SQL = (PROJECT / "sql" / "merge.sql").read_text(encoding="utf-8")
DEFAULT_DB = Path("build/reporting.sqlite3")
MAX_SQLITE_INTEGER = 2**63 - 1

REPORT_QUERY = """
    SELECT report_date, region, document_type, issuer_count, total_documents
    FROM daily_region_totals
    ORDER BY report_date, region, document_type
"""
AUDIT_QUERY = "SELECT * FROM pipeline_runs ORDER BY run_id"
METRICS_QUERY = """
    SELECT COUNT(*) AS selected,
           COUNT(CASE WHEN target.issuer_id IS NULL THEN 1 END) AS inserted,
           COUNT(CASE WHEN staged.source_revision > target.source_revision THEN 1 END) AS updated,
           COUNT(CASE WHEN staged.source_revision < target.source_revision THEN 1 END) AS stale,
           COUNT(CASE WHEN staged.source_revision = target.source_revision THEN 1 END) AS unchanged
    FROM latest_staged_counts AS staged
    LEFT JOIN daily_document_counts AS target
    USING (issuer_id, document_type, report_date)
"""
CONFLICT_QUERY = """
    SELECT staged.issuer_id, staged.document_type, staged.report_date, staged.source_revision
    FROM staged_counts AS staged
    JOIN daily_document_counts AS target
    USING (issuer_id, document_type, report_date, source_revision)
    WHERE staged.region <> target.region
       OR staged.document_count <> target.document_count
    LIMIT 1
"""
AUDIT_INSERT = """
    INSERT INTO pipeline_runs (
        batch_file, source_sha256, received, input_duplicates, superseded, inserted,
        updated, stale, unchanged
    ) VALUES (
        :batch_file, :source_sha256, :received, :input_duplicates, :superseded, :inserted,
        :updated, :stale, :unchanged
    )
"""


class InvalidBatch(ValueError):
    """A source payload violates the batch's data contract."""


class DocumentCount(NamedTuple):
    issuer_id: str
    document_type: str
    report_date: str
    region: str
    document_count: int
    source_revision: int

    @property
    def revision_key(self):
        return self.issuer_id, self.document_type, self.report_date, self.source_revision


def expect_object(value, field):
    if not isinstance(value, dict):
        raise InvalidBatch(f"{field} must be an object")
    return value


def expect_list(value, field):
    if not isinstance(value, list):
        raise InvalidBatch(f"{field} must be an array")
    return value


def expect_text(value, field):
    if not isinstance(value, str) or not value.strip():
        raise InvalidBatch(f"{field} must be a nonempty string")
    return value.strip()


def expect_integer(value, field, minimum):
    if type(value) is not int or not minimum <= value <= MAX_SQLITE_INTEGER:
        raise InvalidBatch(f"{field} must be an integer from {minimum} to {MAX_SQLITE_INTEGER}")
    return value


def expect_date(value, field):
    value = expect_text(value, field)
    try:
        canonical = date.fromisoformat(value).isoformat()
    except ValueError as error:
        raise InvalidBatch(f"{field} must be a calendar date in YYYY-MM-DD format") from error
    if canonical != value:
        raise InvalidBatch(f"{field} must be a calendar date in YYYY-MM-DD format")
    return value


def parse_counts(raw):
    try:
        payload = json.loads(raw)
    except (UnicodeError, json.JSONDecodeError) as error:
        raise InvalidBatch(f"Could not parse the batch as JSON ({error})") from error

    source = expect_object(payload, "batch")
    issuers = expect_list(source.get("issuers"), "issuers")
    received = 0
    unique_rows = {}
    for issuer_index, issuer_item in enumerate(issuers):
        issuer_path = f"issuers[{issuer_index}]"
        issuer = expect_object(issuer_item, issuer_path)
        issuer_id = expect_text(issuer.get("issuer_id"), f"{issuer_path}.issuer_id")
        region = expect_text(issuer.get("region"), f"{issuer_path}.region")
        counts = expect_list(issuer.get("document_counts"), f"{issuer_path}.document_counts")
        for count_index, count_item in enumerate(counts):
            row_path = f"{issuer_path}.document_counts[{count_index}]"
            count = expect_object(count_item, row_path)
            row = DocumentCount(
                issuer_id=issuer_id,
                document_type=expect_text(count.get("document_type"), f"{row_path}.document_type"),
                report_date=expect_date(count.get("report_date"), f"{row_path}.report_date"),
                region=region,
                document_count=expect_integer(count.get("document_count"), f"{row_path}.document_count", 0),
                source_revision=expect_integer(count.get("source_revision"), f"{row_path}.source_revision", 1),
            )
            prior = unique_rows.get(row.revision_key)
            if prior is not None and prior != row:
                raise InvalidBatch(f"Conflicting payloads for source revision {row.revision_key!r}")
            unique_rows[row.revision_key] = row
            received += 1
    return received, list(unique_rows.values())


def load_batch(source: Path, database: Path) -> dict:
    raw = source.read_bytes()
    received, rows = parse_counts(raw)
    fingerprint = sha256(raw).hexdigest()
    database.parent.mkdir(parents=True, exist_ok=True)

    with closing(sqlite3.connect(database, timeout=10)) as connection:
        connection.row_factory = sqlite3.Row
        connection.executescript(SCHEMA_SQL)
        connection.executescript(STAGE_SQL)
        with connection:
            # Acquire the write reservation before classifying rows against the target.
            connection.execute("BEGIN IMMEDIATE")
            connection.executemany(
                """
                INSERT INTO staged_counts (
                    issuer_id, document_type, report_date, region, document_count, source_revision
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                rows,
            )

            conflict = connection.execute(CONFLICT_QUERY).fetchone()
            if conflict is not None:
                raise InvalidBatch(f"Source revision conflicts with the target {tuple(conflict)!r}")

            counts = dict(connection.execute(METRICS_QUERY).fetchone())
            selected = counts.pop("selected")
            summary = {
                "batch_file": source.name,
                "source_sha256": fingerprint,
                "received": received,
                "input_duplicates": received - len(rows),
                "superseded": len(rows) - selected,
                **counts,
            }
            connection.execute(MERGE_SQL)
            run = connection.execute(AUDIT_INSERT, summary)
            return {"run_id": run.lastrowid, **summary}


def read_rows(database: Path, query: str) -> list[dict]:
    readonly_uri = database.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(readonly_uri, uri=True)) as connection:
        connection.row_factory = sqlite3.Row
        return [dict(row) for row in connection.execute(query)]


def run_demo():
    with TemporaryDirectory(prefix="document-reporting-") as directory:
        database = Path(directory) / "reporting.sqlite3"
        for batch in ("initial.json", "correction.json", "correction.json"):
            print(json.dumps(load_batch(PROJECT / "data" / batch, database)))
        print(json.dumps(read_rows(database, REPORT_QUERY), indent=2))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("demo", help="run the sample load, correction, and retry")
    load_parser = commands.add_parser("load", help="load a JSON batch")
    report_parser = commands.add_parser("report", help="show daily document counts by region and type")
    audit_parser = commands.add_parser("audit", help="show committed pipeline runs")
    load_parser.add_argument("source", type=Path, help="path to the input JSON batch")
    for command_parser in (load_parser, report_parser, audit_parser):
        command_parser.add_argument(
            "--db", type=Path, default=DEFAULT_DB, help=f"database path (default: {DEFAULT_DB})"
        )

    args = parser.parse_args(argv)
    try:
        if args.command == "demo":
            run_demo()
        elif args.command == "load":
            print(json.dumps(load_batch(args.source, args.db), indent=2))
        else:
            query = REPORT_QUERY if args.command == "report" else AUDIT_QUERY
            print(json.dumps(read_rows(args.db, query), indent=2))
    except (InvalidBatch, OSError, sqlite3.Error) as error:
        print(f"{args.command}: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
