"""Incrementally load source tables and the bank file into Bronze."""
import argparse
import csv
import hashlib
import json
import shutil
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from psycopg.types.json import Jsonb

from db import connect

DATA = Path(__file__).resolve().parents[1] / "data"
BANK_FILE = DATA / "generated" / "bank_settlements.csv"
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


def read_bank_file():
    content = BANK_FILE.read_bytes()
    # Keep an exact copy of every distinct file for recovery.
    archive = DATA / "archive" / f"{hashlib.sha256(content).hexdigest()}.csv"
    if not archive.exists():
        archive.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(BANK_FILE, archive)
    with open(archive, newline="") as file:
        return [
            (row["settlement_reference"],
             datetime.fromisoformat(row["settlement_date"]), row)
            for row in csv.DictReader(file)
        ]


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
            rows = fetch(watermark)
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
        warehouse.execute(
            """UPDATE audit.pipeline_runs SET status = 'FAILED',
                 finished_at = clock_timestamp(), error_message = %s
               WHERE run_id = %s""",
            (str(error), run_id),
        )
        raise
    print(f"{name:<22} read {len(rows):>6}  written {written:>6}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--full", action="store_true",
                        help="ignore watermarks and re-read everything")
    args = parser.parse_args()
    batch_id = uuid.uuid4()

    with connect("warehouse") as warehouse, \
         connect("merchant") as merchant, connect("gateway") as gateway:
        sources = {"merchant": merchant, "gateway": gateway}
        for conn in (warehouse, merchant, gateway):
            conn.autocommit = True
            # Same time zone everywhere, so checksums stay stable.
            conn.execute("SET TIME ZONE 'UTC'")

        for name, config in SOURCES.items():
            system = config[0]
            run(warehouse, name, system, batch_id,
                lambda mark: extract(
                    sources[system], name, None if args.full else mark))

        run(warehouse, "raw_bank_settlements", "bank", batch_id,
            lambda mark: read_bank_file(), source_file=BANK_FILE.name)


if __name__ == "__main__":
    main()
