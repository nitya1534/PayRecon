"""Build typed, deduplicated Silver tables from Bronze."""
import argparse
import uuid

import psycopg
from psycopg.types.json import Jsonb

from payrecon.db import connect

PIPELINE = "silver_transform"

# silver table: (bronze table, primary key)
TABLES = {
    "customers": ("raw_customers", "customer_id"),
    "merchants": ("raw_merchants", "merchant_id"),
    "orders": ("raw_orders", "order_id"),
    "merchant_refunds": ("raw_merchant_refunds", "refund_id"),
    "payment_attempts": ("raw_payment_attempts", "attempt_id"),
    "payment_events": ("raw_payment_events", "event_id"),
    "gateway_refunds": ("raw_gateway_refunds", "refund_id"),
    "bank_settlements": ("raw_bank_settlements", "settlement_reference"),
}
BAD_ROW = (psycopg.IntegrityError, psycopg.DataError)


def get_watermark(warehouse, table):
    row = warehouse.execute(
        """SELECT last_record_id FROM audit.watermarks
           WHERE pipeline_name = %s AND source_name = %s""",
        (PIPELINE, table),
    ).fetchone()
    return int(row[0]) if row else None


def save_watermark(warehouse, table, max_bronze_id, max_ingested_at, run_id):
    warehouse.execute(
        """INSERT INTO audit.watermarks
             (pipeline_name, source_name, last_updated_at, last_record_id, last_run_id)
           VALUES (%s, %s, %s, %s, %s)
           ON CONFLICT (pipeline_name, source_name) DO UPDATE SET
             last_updated_at = EXCLUDED.last_updated_at,
             last_record_id = EXCLUDED.last_record_id,
             last_run_id = EXCLUDED.last_run_id""",
        (PIPELINE, table, max_ingested_at, str(max_bronze_id), run_id),
    )


def bronze_high_water(warehouse, table):
    bronze = TABLES[table][0]
    row = warehouse.execute(
        f"SELECT MAX(bronze_id), MAX(ingested_at) FROM bronze.{bronze}"
    ).fetchone()
    return row[0], row[1]


def candidates(warehouse, table, since_bronze_id=None):
    """Bronze IDs of the one version of each touched record that Silver should hold."""
    bronze, _key = TABLES[table]
    if table == "payment_events":
        # The first delivery of an event wins.
        partition = "raw_payload->>'event_id'"
        order = "source_record_id::BIGINT"
    else:
        # The newest version of a source record wins.
        partition = "source_record_id"
        order = "source_updated_at DESC, bronze_id DESC"

    if since_bronze_id is None:
        rows = warehouse.execute(
            f"""SELECT DISTINCT ON ({partition}) bronze_id FROM bronze.{bronze}
                ORDER BY {partition}, {order}"""
        ).fetchall()
    else:
        rows = warehouse.execute(
            f"""WITH touched AS (
                  SELECT DISTINCT {partition} AS rec_key
                  FROM bronze.{bronze}
                  WHERE bronze_id > %s
                )
                SELECT DISTINCT ON ({partition}) b.bronze_id
                FROM bronze.{bronze} AS b
                JOIN touched AS t ON b.{partition} = t.rec_key
                ORDER BY {partition}, {order}""",
            (since_bronze_id,),
        ).fetchall()
    return [row[0] for row in rows]


def upsert_sql(warehouse, table):
    bronze, key = TABLES[table]
    columns = [row[0] for row in warehouse.execute(
        """SELECT column_name FROM information_schema.columns
           WHERE table_schema = 'silver' AND table_name = %s
             AND is_generated = 'NEVER' AND column_name <> 'processed_at'
           ORDER BY ordinal_position""", (table,))]
    from_bronze = {"bronze_id", "batch_id", "source_updated_at", "source_file"}
    values = [
        "%(batch)s" if c == "batch_id" else
        f"b.{c}" if c in from_bronze else f"r.{c}"
        for c in columns
    ]
    if table == "payment_events":
        action = "DO NOTHING"
    else:
        changes = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns if c != key)
        action = (f"DO UPDATE SET {changes}, processed_at = clock_timestamp() "
                  "WHERE t.bronze_id IS DISTINCT FROM EXCLUDED.bronze_id")
    return f"""INSERT INTO silver.{table} AS t ({', '.join(columns)})
        SELECT {', '.join(values)}
        FROM bronze.{bronze} AS b,
             jsonb_populate_record(NULL::silver.{table}, b.raw_payload) AS r
        WHERE b.bronze_id = ANY(%(ids)s)
        ON CONFLICT ({key}) {action}"""


def quarantine(warehouse, bronze, bronze_id, batch_id, code, message, severity):
    system, payload = warehouse.execute(
        f"""SELECT source_system, raw_payload FROM bronze.{bronze}
            WHERE bronze_id = %s""", (bronze_id,)).fetchone()
    return warehouse.execute(
        """INSERT INTO silver.quarantine
             (source_system, source_table, bronze_id, batch_id, raw_payload,
              error_code, error_description, severity)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
           ON CONFLICT (source_table, bronze_id, error_code) DO NOTHING""",
        (system, bronze, bronze_id, batch_id, Jsonb(payload),
         code[:100], message, severity)).rowcount


def event_conflicts(warehouse, since_bronze_id=None):
    """Deliveries that reuse an event ID but disagree with the first one."""
    if since_bronze_id is None:
        rows = warehouse.execute(
            """WITH deliveries AS (
                 SELECT bronze_id,
                        raw_payload - 'delivery_id' - 'received_at' AS content,
                        first_value(raw_payload - 'delivery_id' - 'received_at')
                          OVER (PARTITION BY raw_payload->>'event_id'
                                ORDER BY source_record_id::BIGINT) AS original
                 FROM bronze.raw_payment_events)
               SELECT bronze_id FROM deliveries WHERE content <> original"""
        )
    else:
        rows = warehouse.execute(
            """WITH touched AS (
                 SELECT DISTINCT raw_payload->>'event_id' AS event_id
                 FROM bronze.raw_payment_events
                 WHERE bronze_id > %s
               ),
               deliveries AS (
                 SELECT b.bronze_id,
                        b.raw_payload - 'delivery_id' - 'received_at' AS content,
                        first_value(b.raw_payload - 'delivery_id' - 'received_at')
                          OVER (PARTITION BY b.raw_payload->>'event_id'
                                ORDER BY b.source_record_id::BIGINT) AS original
                 FROM bronze.raw_payment_events AS b
                 JOIN touched AS t ON b.raw_payload->>'event_id' = t.event_id)
               SELECT bronze_id FROM deliveries WHERE content <> original""",
            (since_bronze_id,),
        )
    return [row[0] for row in rows.fetchall()]


def transform(warehouse, table, batch_id, run_id, full=False):
    bronze = TABLES[table][0]
    since_bronze_id = None if full else get_watermark(warehouse, table)
    max_bronze_id, max_ingested_at = bronze_high_water(warehouse, table)

    if max_bronze_id is None or (since_bronze_id is not None and max_bronze_id <= since_bronze_id):
        return 0, 0, 0

    ids = candidates(warehouse, table, since_bronze_id)
    sql = upsert_sql(warehouse, table)
    written = rejected = 0
    if ids:
        try:
            with warehouse.transaction():  # fast path: the whole table at once
                written = warehouse.execute(
                    sql, {"batch": batch_id, "ids": ids}).rowcount
        except BAD_ROW:
            # Find the bad rows one at a time and load everything else.
            for bronze_id in ids:
                try:
                    with warehouse.transaction():
                        written += warehouse.execute(
                            sql, {"batch": batch_id, "ids": [bronze_id]}).rowcount
                except BAD_ROW as error:
                    rejected += quarantine(
                        warehouse, bronze, bronze_id, batch_id,
                        error.diag.constraint_name or error.sqlstate,
                        error.diag.message_primary, "HIGH")
    if table == "payment_events":
        for bronze_id in event_conflicts(warehouse, since_bronze_id):
            rejected += quarantine(
                warehouse, bronze, bronze_id, batch_id,
                "EVENT_CONFLICT",
                "Same event ID delivered with different content",
                "CRITICAL")
    save_watermark(warehouse, table, max_bronze_id, max_ingested_at, run_id)
    return len(ids), written, rejected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--full", action="store_true",
                        help="ignore watermarks and rebuild Silver from all Bronze rows")
    args = parser.parse_args()
    batch_id = uuid.uuid4()
    with connect("warehouse") as warehouse:
        warehouse.autocommit = True
        warehouse.execute("SET TIME ZONE 'UTC'")
        for table in TABLES:
            run_id = uuid.uuid4()
            warehouse.execute(
                """INSERT INTO audit.pipeline_runs
                     (run_id, pipeline_name, batch_id) VALUES (%s, %s, %s)""",
                (run_id, f"{PIPELINE}:{table}", batch_id))
            try:
                with warehouse.transaction():
                    read, written, rejected = transform(
                        warehouse, table, batch_id, run_id, full=args.full)
                    warehouse.execute(
                        """UPDATE audit.pipeline_runs SET status = 'SUCCESS',
                             finished_at = clock_timestamp(), rows_read = %s,
                             rows_written = %s, rows_rejected = %s
                           WHERE run_id = %s""",
                        (read, written, rejected, run_id))
            except Exception as error:
                warehouse.execute(
                    """UPDATE audit.pipeline_runs SET status = 'FAILED',
                         finished_at = clock_timestamp(), error_message = %s
                       WHERE run_id = %s""", (str(error), run_id))
                raise
            print(f"{table:<18} candidates {read:>6}  "
                  f"written {written:>6}  rejected {rejected:>4}")


if __name__ == "__main__":
    main()
