import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from pipeline import AUDIT_QUERY, PROJECT, REPORT_QUERY, InvalidBatch, load_batch, read_rows


class DocumentReportingTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.database = self.root / "reporting.sqlite3"
        self.initial = PROJECT / "data" / "initial.json"
        self.correction = PROJECT / "data" / "correction.json"

    def load(self, source):
        return load_batch(source, self.database)

    def facts(self):
        return read_rows(
            self.database,
            "SELECT * FROM daily_document_counts ORDER BY issuer_id, document_type, report_date",
        )

    def test_late_correction_then_retry_changes_each_target_record_once(self):
        first = self.load(self.initial)
        self.assertEqual(
            (first["received"], first["input_duplicates"], first["superseded"], first["inserted"]),
            (5, 1, 1, 3),
        )

        corrected = self.load(self.correction)
        self.assertEqual((corrected["inserted"], corrected["updated"], corrected["stale"]), (1, 1, 1))
        facts_before_retry = self.facts()
        totals_before_retry = read_rows(self.database, REPORT_QUERY)

        replay = self.load(self.correction)
        self.assertEqual(
            (replay["inserted"], replay["updated"], replay["stale"], replay["unchanged"]),
            (0, 0, 1, 2),
        )
        self.assertEqual(facts_before_retry, self.facts())
        self.assertEqual(totals_before_retry, read_rows(self.database, REPORT_QUERY))
        self.assertEqual(
            [
                (row["region"], row["document_type"], row["issuer_count"], row["total_documents"])
                for row in totals_before_retry
            ],
            [("North", "ACADEMIC", 2, 27), ("North", "IDENTITY", 1, 7), ("South", "ACADEMIC", 1, 8)],
        )
        self.assertEqual(len(read_rows(self.database, AUDIT_QUERY)), 3)
        self.assertEqual(corrected["source_sha256"], replay["source_sha256"])

    def test_conflicting_current_revision_rejects_entire_batch(self):
        self.load(self.initial)
        facts_before = self.facts()
        audit_before = read_rows(self.database, AUDIT_QUERY)

        payload = json.loads(self.correction.read_text(encoding="utf-8"))
        payload["issuers"][0]["document_counts"][0]["source_revision"] = 2
        conflict = self.root / "conflict.json"
        conflict.write_text(json.dumps(payload), encoding="utf-8")

        with self.assertRaisesRegex(InvalidBatch, "conflicts with the target"):
            self.load(conflict)
        self.assertEqual(facts_before, self.facts())
        self.assertEqual(audit_before, read_rows(self.database, AUDIT_QUERY))

    def test_invalid_calendar_date_leaves_database_untouched(self):
        payload = json.loads(self.initial.read_text(encoding="utf-8"))
        payload["issuers"][0]["document_counts"][0]["report_date"] = "2026-10-32"
        bad_date = self.root / "bad_date.json"
        bad_date.write_text(json.dumps(payload), encoding="utf-8")

        with self.assertRaisesRegex(InvalidBatch, "report_date must be a calendar date"):
            self.load(bad_date)
        self.assertFalse(self.database.exists())

    def test_concurrent_delivery_counts_only_one_batch_as_a_write(self):
        self.load(self.initial)
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(self.load, (self.correction, self.correction)))
        self.assertEqual(sorted(run["inserted"] for run in outcomes), [0, 1])
        self.assertEqual(sorted(run["updated"] for run in outcomes), [0, 1])

        self.assertEqual(len(self.facts()), 4)


if __name__ == "__main__":
    unittest.main()
