"""Integration tests for PayRecon V3 (PostgreSQL + Medallion + SCD2).

Run explicitly against running PostgreSQL databases (resets data to a 500-order fixture):

    $env:PAYRECON_TEST_PG = "1"
    python -m unittest tests.test_v3_postgres -v
"""
import csv
import hashlib
import json
import os
import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GENERATED = ROOT / "data" / "generated"
BANK_FILE = GENERATED / "bank_settlements.csv"
MANIFEST_FILE = GENERATED / "manifest.json"
EXPECTED_FILE = GENERATED / "expected_outcomes.csv"


def run_module(module, *args):
    result = subprocess.run(
        [sys.executable, "-m", f"payrecon.{module}", *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"payrecon.{module} {' '.join(args)} failed "
            f"(exit {result.returncode}):\nSTDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"
        )
    return result.stdout


def gold_snapshot(warehouse):
    return warehouse.execute(
        """SELECT f.transaction_id, s.status_code,
                  f.expected_net_paise, f.actual_net_paise, f.merchant_key
           FROM gold.fact_reconciliation f
           JOIN gold.dim_reconciliation_status s USING (status_key)
           ORDER BY f.transaction_id"""
    ).fetchall()


@unittest.skipUnless(
    os.environ.get("PAYRECON_TEST_PG") == "1",
    "Set PAYRECON_TEST_PG=1 to run PostgreSQL V3 integration tests",
)
class PayReconV3PostgresTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from payrecon.db import connect

        cls.connect = staticmethod(connect)
        run_module("generate_data", "--orders", "500", "--seed", "7", "--reset")

    def test_01_fresh_pipeline_matches_expected(self):
        run_module("run_pipeline")
        with self.connect("warehouse") as warehouse:
            actual = dict(
                warehouse.execute(
                    """SELECT f.transaction_id, s.status_code
                       FROM gold.fact_reconciliation f
                       JOIN gold.dim_reconciliation_status s USING (status_key)"""
                ).fetchall()
            )
            self.assertEqual(len(actual), 500)
            with open(EXPECTED_FILE, newline="") as file:
                expected = list(csv.DictReader(file))
            self.assertEqual(len(expected), 500)
            for row in expected:
                self.assertEqual(
                    actual.get(row["transaction_id"]),
                    row["expected_status"],
                    f"Mismatch for {row['transaction_id']} ({row['scenario']})",
                )
            self.assertIn("NO_ORDER", set(actual.values()))
            self.assertGreaterEqual(len(set(actual.values())), 11)

            # First Silver run quarantines only the injected EVENT_CONFLICT rows.
            silver_rejected = warehouse.execute(
                """SELECT sum(rows_rejected) FROM audit.pipeline_runs
                   WHERE pipeline_name LIKE 'silver_transform:%'"""
            ).fetchone()[0]
            expected_conflicts = sum(
                1 for r in expected if r["expected_status"] == "EVENT_CONFLICT"
            )
            self.assertEqual(silver_rejected, expected_conflicts)

    def test_02_idempotent_replay_is_zero_work(self):
        run_module("run_pipeline")
        with self.connect("warehouse") as warehouse:
            latest_pipeline_started = warehouse.execute(
                """SELECT started_at FROM audit.pipeline_runs
                   WHERE pipeline_name = 'pipeline'
                   ORDER BY started_at DESC LIMIT 1"""
            ).fetchone()[0]
            rows = warehouse.execute(
                """SELECT split_part(pipeline_name, ':', 1) AS stage,
                          sum(rows_read), sum(rows_written), sum(rows_rejected)
                   FROM audit.pipeline_runs
                   WHERE started_at >= %s AND pipeline_name <> 'pipeline'
                   GROUP BY stage""",
                (latest_pipeline_started,),
            ).fetchall()
            stats = {stage: (read, written, rejected) for stage, read, written, rejected in rows}
            self.assertEqual(stats["bronze_ingestion"][1], 0)
            self.assertEqual(stats["silver_transform"], (0, 0, 0))
            self.assertEqual(stats["reconciliation"], (0, 0, 0))

    def test_03_selective_matches_full(self):
        with self.connect("warehouse") as warehouse:
            before = gold_snapshot(warehouse)
        run_module("reconcile", "--full")
        with self.connect("warehouse") as warehouse:
            after = gold_snapshot(warehouse)
        self.assertEqual(before, after)

    def test_04_checksum_mismatch_recovers_from_archive(self):
        manifest = json.loads(MANIFEST_FILE.read_text(encoding="utf-8"))
        original = BANK_FILE.read_bytes()
        self.assertEqual(hashlib.sha256(original).hexdigest(), manifest["sha256"])

        BANK_FILE.write_bytes(original + b"corrupt")
        run_module("run_pipeline")

        self.assertEqual(BANK_FILE.read_bytes(), original)
        with self.connect("warehouse") as warehouse:
            actions = warehouse.execute(
                """SELECT action_taken, outcome FROM audit.recovery_log
                   WHERE issue_code = 'CHECKSUM_MISMATCH'
                   ORDER BY recovery_id DESC LIMIT 2"""
            ).fetchall()
            self.assertIn(("REJECTED_INBOX_FILE", "RETRY"), actions)
            self.assertIn(("RESTORED_FROM_ARCHIVE", "RECOVERED"), actions)

    def test_05_missing_file_recovers_from_archive(self):
        manifest = json.loads(MANIFEST_FILE.read_text(encoding="utf-8"))
        BANK_FILE.unlink()
        run_module("run_pipeline")

        self.assertTrue(BANK_FILE.exists())
        self.assertEqual(
            hashlib.sha256(BANK_FILE.read_bytes()).hexdigest(),
            manifest["sha256"],
        )
        with self.connect("warehouse") as warehouse:
            actions = warehouse.execute(
                """SELECT action_taken, outcome FROM audit.recovery_log
                   WHERE issue_code = 'MISSING_FILE'
                   ORDER BY recovery_id DESC LIMIT 2"""
            ).fetchall()
            self.assertIn(("REJECTED_INBOX_FILE", "RETRY"), actions)
            self.assertIn(("RESTORED_FROM_ARCHIVE", "RECOVERED"), actions)

    def test_06_scd_type_2_preserves_historical_merchant_key(self):
        with self.connect("warehouse") as warehouse:
            merchant_id, old_key, old_rate = warehouse.execute(
                """SELECT m.merchant_id, m.merchant_key, m.commission_rate
                   FROM gold.dim_merchant m
                   JOIN gold.fact_reconciliation f ON f.merchant_key = m.merchant_key
                   WHERE m.is_current = TRUE
                   LIMIT 1"""
            ).fetchone()
            pinned_txns = [
                row[0]
                for row in warehouse.execute(
                    "SELECT transaction_id FROM gold.fact_reconciliation WHERE merchant_key = %s",
                    (old_key,),
                ).fetchall()
            ]
            self.assertTrue(pinned_txns)

        new_rate = 3.25 if float(old_rate) != 3.25 else 4.50
        with self.connect("merchant") as merchant:
            merchant.execute(
                "UPDATE merchant.merchants SET commission_rate = %s WHERE merchant_id = %s",
                (new_rate, merchant_id),
            )

        run_module("run_pipeline")
        with self.connect("warehouse") as warehouse:
            versions = warehouse.execute(
                """SELECT merchant_key, commission_rate, is_current, valid_to IS NOT NULL
                   FROM gold.dim_merchant
                   WHERE merchant_id = %s
                   ORDER BY merchant_key""",
                (merchant_id,),
            ).fetchall()
            self.assertEqual(len(versions), 2)
            self.assertEqual(versions[0][0], old_key)
            self.assertFalse(versions[0][2])
            self.assertTrue(versions[0][3])
            self.assertTrue(versions[1][2])
            self.assertFalse(versions[1][3])
            self.assertEqual(float(versions[1][1]), new_rate)

            # Historical facts stay pinned to old merchant_key even after --full.
            run_module("reconcile", "--full")
            keys = warehouse.execute(
                """SELECT DISTINCT merchant_key FROM gold.fact_reconciliation
                   WHERE transaction_id = ANY(%s)""",
                (pinned_txns,),
            ).fetchall()
            self.assertEqual(keys, [(old_key,)])

    def test_07_incremental_change_evaluates_only_impacted_txn(self):
        with self.connect("warehouse") as warehouse:
            txn = warehouse.execute(
                """SELECT f.transaction_id
                   FROM gold.fact_reconciliation f
                   JOIN gold.dim_reconciliation_status s USING (status_key)
                   WHERE s.status_code = 'MATCHED'
                   LIMIT 1"""
            ).fetchone()[0]

        with self.connect("merchant") as merchant:
            merchant.execute(
                """UPDATE merchant.orders
                   SET fee_amount_paise = fee_amount_paise + 100
                   WHERE transaction_id = %s""",
                (txn,),
            )

        run_module("run_pipeline")
        with self.connect("warehouse") as warehouse:
            rows_read, rows_written = warehouse.execute(
                """SELECT rows_read, rows_written FROM audit.pipeline_runs
                   WHERE pipeline_name = 'reconciliation'
                   ORDER BY started_at DESC LIMIT 1"""
            ).fetchone()
            self.assertEqual((rows_read, rows_written), (1, 1))
            new_status = warehouse.execute(
                """SELECT s.status_code
                   FROM gold.fact_reconciliation f
                   JOIN gold.dim_reconciliation_status s USING (status_key)
                   WHERE f.transaction_id = %s""",
                (txn,),
            ).fetchone()[0]
            self.assertEqual(new_status, "NET_MISMATCH")


if __name__ == "__main__":
    unittest.main()
