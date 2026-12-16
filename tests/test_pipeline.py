import csv
import json
from pathlib import Path
import shutil
import sqlite3
import tempfile
import unittest
from contextlib import closing
from payrecon.fixtures import START, LATER, NEXT_DAY, make_sources, digest
from payrecon.engine import run_pipeline
from payrecon.report import publish


class PayReconTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "test"
        make_sources(self.root, 1000)

    def query(self, sql):
        with closing(sqlite3.connect(self.root / "payrecon.db")) as db:
            return db.execute(sql).fetchall()

    def test_missing_and_corrupt_files_recovered(self):
        first = run_pipeline(self.root, START, False)
        self.assertEqual(first["missing"], ["bank_18.csv", "bank_19.csv"])
        self.assertEqual(first["summary"]["SOURCE_GAP"], 98)
        fixed = run_pipeline(self.root, START)
        self.assertEqual(fixed["loaded"], 2)
        self.assertEqual(fixed["missing"], [])
        self.assertEqual(self.query("SELECT COUNT(*) FROM audit WHERE action='RESTORED'"), [(2,)])
        self.assertEqual(self.query("SELECT current, COUNT(*) FROM history WHERE previous='SOURCE_GAP' "
                                    "GROUP BY current ORDER BY current"), [("MATCHED", 96), ("OVERDUE", 2)])

    def test_results_match_clean_full_load(self):
        run_pipeline(self.root, START, False)
        run_pipeline(self.root, START)
        recovered = run_pipeline(self.root, LATER)
        clean = self.root.parent / "clean"
        make_sources(clean, 1000)
        shutil.copytree(clean / "archive", clean / "inbox", dirs_exist_ok=True)
        reference = run_pipeline(clean, LATER, False)
        self.assertEqual(reference["result_hash"], recovered["result_hash"])

    def test_replay_no_changes(self):
        baseline = run_pipeline(self.root, LATER)
        repeat = run_pipeline(self.root, LATER)
        self.assertEqual(repeat["loaded"], 0)
        self.assertEqual(repeat["result_hash"], baseline["result_hash"])
        self.assertEqual(self.query("SELECT COUNT(*) FROM history WHERE run=2"), [(0,)])
        self.assertEqual(self.query("SELECT COUNT(*) FROM accepted"), [(23,)])

    def test_corrupted_archive_cannot_create_a_match(self):
        archive = self.root / "archive" / "bank_18.csv"
        original = archive.read_bytes()
        archive.write_text("reference,txn,net\nB18,TX-0000019,7000\n")
        result = run_pipeline(self.root, START)
        self.assertEqual(result["missing"], ["bank_18.csv"])
        self.assertEqual(self.query("SELECT status FROM results WHERE txn='TX-0000019'"), [("SOURCE_GAP",)])
        self.assertEqual(self.query("SELECT COUNT(*) FROM audit WHERE action='BLOCKED'"), [(1,)])
        archive.write_bytes(original)
        self.assertEqual(run_pipeline(self.root, START)["loaded"], 1)
        self.assertEqual(self.query("SELECT status FROM results WHERE txn='TX-0000019'"), [("OVERDUE",)])

    def test_duplicate_and_conflicting_events(self):
        output = run_pipeline(self.root, LATER)
        self.assertGreater(output["duplicates"], 0)
        self.assertEqual(self.query("SELECT status,gateway_count FROM results WHERE txn='TX-0000001'"),
                         [("MATCHED", 1)])
        self.assertEqual(output["summary"], dict(MATCHED=962, EVENT_CONFLICT=2, MULTIPLE_CAPTURES=2,
            NO_ORDER=1, NO_GATEWAY=4, GROSS_MISMATCH=2, REFUND_MISMATCH=2, OVERDUE=6,
            NET_MISMATCH=10, MULTIPLE_SETTLEMENTS=5, WAITING=4))

    def test_partial_refund_and_fee(self):
        run_pipeline(self.root, START)
        gross, refund, fee, expected, received = self.query(
            "SELECT gross, refund, fee, expected, received FROM orders JOIN results USING(txn) "
            "WHERE txn='TX-0000001'")[0]
        self.assertGreater(refund, 0)
        self.assertEqual(gross - refund - fee, expected)
        self.assertEqual(expected, received)

    def test_deadlines_and_late_arrival(self):
        self.assertEqual(run_pipeline(self.root, START)["summary"]["WAITING"], 9)
        self.assertEqual(run_pipeline(self.root, LATER)["summary"]["WAITING"], 4)
        final = run_pipeline(self.root, NEXT_DAY)
        self.assertNotIn("WAITING", final["summary"])
        self.assertEqual(final["summary"]["OVERDUE"], 10)

    def test_critical_source_failure_rolls_back(self):
        for folder in ["archive", "inbox"]:
            (self.root / folder / "gateway.jsonl").unlink()
        with self.assertRaisesRegex(ValueError, "Core source"):
            run_pipeline(self.root, START)
        for table in ("orders", "runs", "accepted", "results"):
            self.assertEqual(self.query("SELECT COUNT(*) FROM " + table), [(0,)])

    def test_file_savepoint_rolls_back_valid_prefix(self):
        path = self.root / "inbox" / "bank_00.csv"
        with path.open("a") as stream:
            stream.write("Z,TX-0000001,invalid\n")
        manifest = self.root / "manifest.json"
        meta = json.loads(manifest.read_text())
        for f in meta["files"]:
            if f["name"] == path.name:
                f["sha256"] = digest(path)
        manifest.write_text(json.dumps(meta))
        self.assertEqual(run_pipeline(self.root, START)["missing"], ["bank_00.csv"])
        self.assertEqual(self.query("SELECT COUNT(*) FROM bank WHERE source='bank_00.csv'"), [(0,)])

    def test_immutable_manifest_and_monotonic_clock(self):
        run_pipeline(self.root, LATER)
        with self.assertRaisesRegex(ValueError, "backwards"):
            run_pipeline(self.root, START)
        with (self.root / "manifest.json").open("a") as f:
            f.write(" ")
        with self.assertRaisesRegex(ValueError, "Manifest changed"):
            run_pipeline(self.root, LATER)

    def test_export_contains_only_open_cases(self):
        run_pipeline(self.root, LATER)
        publish(self.root)
        with (self.root / "exceptions.csv").open() as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(len(rows), 38)
        self.assertNotIn("MATCHED", {r["status"] for r in rows})
        report = (self.root / "report.html").read_text(encoding="utf-8")
        self.assertNotIn("__PAYLOAD__", report)
        self.assertIn("TX-0000019", report)


if __name__ == "__main__":
    unittest.main()
