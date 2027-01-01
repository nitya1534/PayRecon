"""Incrementally load source tables and the bank file into Bronze."""
import argparse
import csv
import hashlib
import json
import shutil
import uuid
from datetime import datetime, timedelta
from pathlib import Path

from psycopg.types.json import Jsonb

from payrecon.db import connect

DATA = Path(__file__).resolve().parents[1] / "data"
GENERATED = DATA / "generated"
BANK_FILE = GENERATED / "bank_settlements.csv"
MANIFEST_FILE = GENERATED / "manifest.json"
ARCHIVE_DIR = DATA / "archive"
# Re-read a little before the watermark so late commits are not missed.
# The Bronze unique constraint discards rows that were already loaded.
TIME_OVERLAP = timedelta(minutes=5)
ID_OVERLAP = 1000

# bronze table: (database, source table, id column, timestamp column, cursor)
SOURCES = {
    "raw_customers": ("merchant", "merchant.customers", "customer_id", "updated_at", "time"),
    "raw_merchants": ("merchant", "merchant.merchants", "merchant_id", "updated_at", "time"),
    "raw_orders": ("merchant", "merchant.orders", "order_id", "updated_at", "time"),
    "raw_merchant_refunds": ("merchant", "merchant.refunds", "refund_id", "updated_at", "time"),
    "raw_payment_attempts": ("gateway", "gateway.payment_attempts", "attempt_id", "updated_at", "time"),
    # Events are append-only and can arrive late, so follow the delivery ID.
    "raw_payment_events": ("gateway", "gateway.payment_events", "delivery_id", "received_at", "id"),
    "raw_gateway_refunds": ("gateway", "gateway.gateway_refunds", "refund_id", "updated_at", "time"),
}


def digest(payload):
    text = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode()).hexdigest()


def extract(source, name, watermark):
    """Return (record id, updated at, payload) for new or changed rows."""
    _, table, id_col, time_col, cursor = SOURCES[name]
    query = f"SELECT t.{id_col}, t.{time_col}, to_jsonb(t) FROM {table} AS t"
    params = []
    if watermark and cursor == "time":
        query += f" WHERE t.{time_col} > %s"
        params = [watermark[0] - TIME_OVERLAP]
    elif watermark:
        query += f" WHERE t.{id_col} > %s"
        params = [int(watermark[1]) - ID_OVERLAP]
    return source.execute(query + f" ORDER BY t.{id_col}", params).fetchall()


def sha256_bytes(content):
    return hashlib.sha256(content).hexdigest()


def load_expected_bank_digest():
    if not MANIFEST_FILE.exists():
        raise FileNotFoundError(
            f"Missing {MANIFEST_FILE}. Run python -m payrecon.generate_data first."
        )
    manifest = json.loads(MANIFEST_FILE.read_text(encoding="utf-8"))
    expected = manifest.get("sha256")
    if not isinstance(expected, str) or len(expected) != 64:
        raise ValueError(f"Invalid manifest SHA-256 in {MANIFEST_FILE}")
    return expected.lower()


def parse_bank_csv(content):
    text = content.decode("utf-8")
    return [
        (row["settlement_reference"],
         datetime.fromisoformat(row["settlement_date"]), row)
        for row in csv.DictReader(text.splitlines())
    ]


def read_bank_file(events):
    """Verify bank file against manifest SHA-256 and restore from archive if needed."""
    expected = load_expected_bank_digest()
    issue_code = None
    actual = None

    if BANK_FILE.exists():
        content = BANK_FILE.read_bytes()
        actual = sha256_bytes(content)
        if actual == expected:
            return parse_bank_csv(content)
        issue_code = "CHECKSUM_MISMATCH"
        events.append((
            "raw_bank_settlements", issue_code, "REJECTED_INBOX_FILE", 1, "RETRY",
            {"file": BANK_FILE.name, "expected_sha256": expected, "actual_sha256": actual},
        ))
    else:
        issue_code = "MISSING_FILE"
        events.append((
            "raw_bank_settlements", issue_code, "REJECTED_INBOX_FILE", 1, "RETRY",
            {"file": BANK_FILE.name, "expected_sha256": expected, "actual_sha256": None},
        ))

    archive = ARCHIVE_DIR / f"{expected}.csv"
    if not archive.exists():
        events.append((
            "raw_bank_settlements", issue_code, "ARCHIVE_CHECK_FAILED", 1, "FAILED",
            {"file": BANK_FILE.name, "expected_sha256": expected, "reason": "Archive copy missing"},
        ))
        raise FileNotFoundError(
            f"Bank file {issue_code} and verified archive copy not found: {archive}"
        )

    archived_content = archive.read_bytes()
    archived_sha = sha256_bytes(archived_content)
    if archived_sha != expected:
        events.append((
            "raw_bank_settlements", "ARCHIVE_CORRUPT", "ARCHIVE_CHECK_FAILED", 1, "FAILED",
            {"file": archive.name, "expected_sha256": expected, "actual_sha256": archived_sha},
        ))
        raise ValueError(
            f"Archived bank file checksum mismatch: expected {expected}, got {archived_sha}"
        )

    # Restore atomically so the inbox holds the verified file again.
    BANK_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = BANK_FILE.with_suffix(".csv.tmp")
    shutil.copyfile(archive, tmp_path)
    tmp_path.replace(BANK_FILE)
    events.append((
        "raw_bank_settlements", issue_code, "RESTORED_FROM_ARCHIVE", 1, "RECOVERED",
        {"file": BANK_FILE.name, "sha256": expected, "archive": archive.name},
    ))
    print(f"raw_bank_settlements   recovered from verified archive ({expected[:12]}...)")
    return parse_bank_csv(archived_content)


def log_recovery_events(warehouse, run_id, events):
    for source_name, issue_code, action_taken, attempt_no, outcome, details in events:
        warehouse.execute(
            """INSERT INTO audit.recovery_log
                 (run_id, source_name, issue_code, action_taken,
                  attempt_number, outcome, details)
               VALUES (%s, %s, %s, %s, %s, %s, %s)""",
            (run_id, source_name, issue_code, action_taken,
             attempt_no, outcome, Jsonb(details)),
        )


def load(warehouse, name, system, rows, batch_id, source_file=None):
    values = []
    for record_id, updated_at, payload in rows:
        checksum = digest(payload)
        values.append((system, str(record_id), checksum, batch_id,
                       Jsonb(payload), updated_at, checksum, source_file))
    if not values:
        return 0
    with warehouse.cursor() as cur:
        cur.executemany(
            f"""INSERT INTO bronze.{name}
                (source_system, source_record_id, source_version, batch_id,
                 raw_payload, source_updated_at, record_hash, source_file)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (source_system, source_record_id, source_version)
                DO NOTHING""",
            values,
        )
        return cur.rowcount


def run(warehouse, name, system, batch_id, fetch, source_file=None):
    pipeline = "bronze_ingestion"
    run_id = uuid.uuid4()
    events = []
    warehouse.execute(
        """INSERT INTO audit.pipeline_runs (run_id, pipeline_name, batch_id)
           VALUES (%s, %s, %s)""",
        (run_id, f"{pipeline}:{name}", batch_id),
    )
    try:
        # Rows, watermark and run status are saved together or not at all.
        with warehouse.transaction():
            watermark = warehouse.execute(
                """SELECT last_updated_at, last_record_id FROM audit.watermarks
                   WHERE pipeline_name = %s AND source_name = %s""",
                (pipeline, name),
            ).fetchone()
            rows = fetch(watermark, events)
            written = load(warehouse, name, system, rows, batch_id, source_file)
            if rows and source_file is None:
                by_id = SOURCES[name][4] == "id"
                last = max(rows, key=lambda r: r[0] if by_id else (r[1], r[0]))
                warehouse.execute(
                    """INSERT INTO audit.watermarks VALUES (%s, %s, %s, %s, %s)
                       ON CONFLICT (pipeline_name, source_name) DO UPDATE SET
                         last_updated_at = EXCLUDED.last_updated_at,
                         last_record_id = EXCLUDED.last_record_id,
                         last_run_id = EXCLUDED.last_run_id""",
                    (pipeline, name, last[1], str(last[0]), run_id),
                )
            warehouse.execute(
                """UPDATE audit.pipeline_runs SET status = 'SUCCESS',
                     finished_at = clock_timestamp(), rows_read = %s,
                     rows_written = %s WHERE run_id = %s""",
                (len(rows), written, run_id),
            )
    except Exception as error:
        log_recovery_events(warehouse, run_id, events)
        warehouse.execute(
            """UPDATE audit.pipeline_runs SET status = 'FAILED',
                 finished_at = clock_timestamp(), error_message = %s
               WHERE run_id = %s""",
            (str(error), run_id),
        )
        raise
    log_recovery_events(warehouse, run_id, events)
    print(f"{name:<22} read {len(rows):>6}  written {written:>6}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--full", action="store_true",
                        help="ignore watermarks and re-read everything")
    args = parser.parse_args()
    batch_id = uuid.uuid4()
    failed = []

    with connect("warehouse") as warehouse, \
         connect("merchant") as merchant, connect("gateway") as gateway:
        sources = {"merchant": merchant, "gateway": gateway}
        for conn in (warehouse, merchant, gateway):
            conn.autocommit = True
            # Same time zone everywhere, so checksums stay stable.
            conn.execute("SET TIME ZONE 'UTC'")

        for name, config in SOURCES.items():
            system = config[0]
            try:
                run(warehouse, name, system, batch_id,
                    lambda mark, _events, s=system, n=name: extract(
                        sources[s], n, None if args.full else mark))
            except Exception as error:
                failed.append(name)
                print(f"{name:<22} FAILED: {error}")

        try:
            run(warehouse, "raw_bank_settlements", "bank", batch_id,
                lambda _mark, events: read_bank_file(events),
                source_file=BANK_FILE.name)
        except Exception as error:
            failed.append("raw_bank_settlements")
            print(f"{'raw_bank_settlements':<22} FAILED: {error}")

    if failed:
        raise SystemExit(f"Ingestion failed for: {', '.join(failed)}")


if __name__ == "__main__":
    main()
