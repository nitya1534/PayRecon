"""Reconcile Silver records and load the Gold star schema."""
import argparse
import csv
import uuid
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from payrecon.db import connect

PIPELINE = "reconciliation"
EXPECTED = (Path(__file__).resolve().parents[1]
            / "data" / "generated" / "expected_outcomes.csv")
SILVER_TIME_SOURCES = [
    "silver.orders",
    "silver.payment_attempts",
    "silver.merchant_refunds",
    "silver.gateway_refunds",
    "silver.bank_settlements",
]

# SCD Type 2: expire changed current merchant rows, then insert new versions.
DIM_MERCHANT_EXPIRE = """
UPDATE gold.dim_merchant AS d
SET is_current = FALSE,
    valid_to = clock_timestamp(),
    updated_at = clock_timestamp()
FROM silver.merchants AS s
WHERE d.merchant_id = s.merchant_id
  AND d.is_current = TRUE
  AND (d.merchant_name, d.category, d.commission_rate, d.is_active)
      IS DISTINCT FROM
      (s.merchant_name, s.category, s.commission_rate, s.is_active)
"""

DIM_MERCHANT_INSERT = """
INSERT INTO gold.dim_merchant
  (merchant_id, merchant_name, category, commission_rate, is_active,
   valid_from, valid_to, is_current)
SELECT s.merchant_id, s.merchant_name, s.category, s.commission_rate,
       s.is_active, clock_timestamp(), NULL, TRUE
FROM silver.merchants AS s
WHERE NOT EXISTS (
    SELECT 1 FROM gold.dim_merchant AS d
    WHERE d.merchant_id = s.merchant_id
      AND d.is_current = TRUE
)
"""

WORKLIST_FULL = """
CREATE TEMP TABLE worklist ON COMMIT DROP AS
SELECT transaction_id FROM silver.orders
UNION SELECT transaction_id FROM silver.payment_attempts
UNION SELECT transaction_id FROM silver.bank_settlements
"""

# One row per transaction ID in the worklist.
# Preserves historical merchant_key when an order's merchant_id has not changed (SCD2).
EVALUATE = """
CREATE TEMP TABLE result ON COMMIT DROP AS
WITH attempts AS (
  SELECT transaction_id, count(*) AS attempts,
    count(*) FILTER (WHERE payment_status = 'CAPTURED') AS captures,
    max(amount_paise) FILTER (WHERE payment_status = 'CAPTURED') AS captured,
    (array_agg(payment_method ORDER BY
       (payment_status = 'CAPTURED') DESC, attempt_number))[1] AS method
  FROM silver.payment_attempts
  WHERE transaction_id IN (SELECT transaction_id FROM worklist)
  GROUP BY transaction_id
),
merchant_refunds AS (
  SELECT r.order_id, sum(r.refund_amount_paise) AS amount
  FROM silver.merchant_refunds r
  JOIN silver.orders o USING (order_id)
  WHERE r.refund_status = 'PROCESSED'
    AND o.transaction_id IN (SELECT transaction_id FROM worklist)
  GROUP BY r.order_id
),
gateway_refunds AS (
  SELECT a.transaction_id, sum(g.refund_amount_paise) AS amount
  FROM silver.gateway_refunds g
  JOIN silver.payment_attempts a USING (attempt_id)
  WHERE g.refund_status = 'PROCESSED'
    AND a.transaction_id IN (SELECT transaction_id FROM worklist)
  GROUP BY a.transaction_id
),
bank AS (
  SELECT transaction_id, count(*) AS settlements,
    sum(net_amount_paise) AS net, min(settlement_date) AS settled_at
  FROM silver.bank_settlements
  WHERE transaction_id IN (SELECT transaction_id FROM worklist)
  GROUP BY transaction_id
),
conflicts AS (
  SELECT DISTINCT a.transaction_id
  FROM silver.quarantine q
  JOIN silver.payment_attempts a
    ON a.attempt_id = (q.raw_payload->>'attempt_id')::BIGINT
  WHERE q.error_code = 'EVENT_CONFLICT'
    AND q.resolution_status <> 'RESOLVED'
    AND a.transaction_id IN (SELECT transaction_id FROM worklist)
),
feed AS (  -- did the latest bank file load succeed?
  SELECT coalesce((SELECT status = 'SUCCESS' FROM audit.pipeline_runs
    WHERE pipeline_name = 'bronze_ingestion:raw_bank_settlements'
    ORDER BY started_at DESC LIMIT 1), FALSE) AS bank_ok
)
SELECT i.transaction_id,
  to_char(o.order_date, 'YYYYMMDD')::INTEGER AS date_key,
  CASE
    WHEN prev_m.merchant_id = o.merchant_id THEN prev.merchant_key
    ELSE m.merchant_key
  END AS merchant_key,
  p.payment_method_key,
  o.gross_amount_paise, o.fee_amount_paise,
  coalesce(mr.amount, 0)::BIGINT AS refund_amount_paise,
  b.net::BIGINT AS actual_net_paise,
  coalesce(a.attempts, 0)::INTEGER AS payment_attempt_count,
  coalesce(b.settlements, 0)::INTEGER AS settlement_count,
  o.settlement_due_at, b.settled_at,
  CASE  -- the first rule that applies wins
    WHEN o.order_id IS NULL THEN 'NO_ORDER'
    WHEN a.transaction_id IS NULL THEN 'NO_GATEWAY'
    WHEN c.transaction_id IS NOT NULL THEN 'EVENT_CONFLICT'
    WHEN a.captures > 1 THEN 'MULTIPLE_CAPTURES'
    WHEN a.captured IS DISTINCT FROM o.gross_amount_paise
      THEN 'GROSS_MISMATCH'
    WHEN coalesce(mr.amount, 0) <> coalesce(gr.amount, 0)
      THEN 'REFUND_MISMATCH'
    WHEN b.settlements > 1 THEN 'MULTIPLE_SETTLEMENTS'
    WHEN b.transaction_id IS NULL AND o.settlement_due_at > now()
      THEN 'WAITING'
    WHEN b.transaction_id IS NULL AND NOT feed.bank_ok THEN 'SOURCE_GAP'
    WHEN b.transaction_id IS NULL THEN 'OVERDUE'
    WHEN b.net <> o.gross_amount_paise - o.fee_amount_paise
                  - coalesce(mr.amount, 0) THEN 'NET_MISMATCH'
    ELSE 'MATCHED'
  END AS status_code
FROM worklist i
CROSS JOIN feed
LEFT JOIN silver.orders o USING (transaction_id)
LEFT JOIN attempts a USING (transaction_id)
LEFT JOIN merchant_refunds mr ON mr.order_id = o.order_id
LEFT JOIN gateway_refunds gr USING (transaction_id)
LEFT JOIN bank b USING (transaction_id)
LEFT JOIN conflicts c USING (transaction_id)
LEFT JOIN gold.fact_reconciliation prev USING (transaction_id)
LEFT JOIN gold.dim_merchant prev_m ON prev_m.merchant_key = prev.merchant_key
LEFT JOIN gold.dim_merchant m
  ON m.merchant_id = o.merchant_id AND m.is_current = TRUE
LEFT JOIN gold.dim_payment_method p ON p.payment_method = a.method
"""

# Record new and changed decisions before the fact table is updated.
HISTORY = """
INSERT INTO audit.reconciliation_history
  (run_id, transaction_id, old_status, new_status)
SELECT %s, r.transaction_id, s.status_code, r.status_code
FROM result r
LEFT JOIN gold.fact_reconciliation f USING (transaction_id)
LEFT JOIN gold.dim_reconciliation_status s ON s.status_key = f.status_key
WHERE s.status_code IS DISTINCT FROM r.status_code
"""

COLUMNS = [
    "transaction_id", "date_key", "merchant_key", "payment_method_key",
    "status_key", "gross_amount_paise", "fee_amount_paise",
    "refund_amount_paise", "actual_net_paise", "payment_attempt_count",
    "settlement_count", "settlement_due_at", "settled_at",
]


def upsert_sql():
    names = ", ".join(COLUMNS)
    selected = ", ".join(
        "s.status_key" if c == "status_key" else f"r.{c}" for c in COLUMNS)
    changes = ", ".join(f"{c} = EXCLUDED.{c}" for c in COLUMNS[1:])
    old = ", ".join(f"f.{c}" for c in COLUMNS)
    new = ", ".join(f"EXCLUDED.{c}" for c in COLUMNS)
    return f"""
    INSERT INTO gold.fact_reconciliation AS f ({names}, batch_id)
    SELECT {selected}, %s FROM result r
    JOIN gold.dim_reconciliation_status s USING (status_code)
    ON CONFLICT (transaction_id) DO UPDATE SET {changes},
      batch_id = EXCLUDED.batch_id, reconciled_at = clock_timestamp(),
      is_recovered = f.is_recovered OR (
        f.status_key <> EXCLUDED.status_key AND f.status_key =
          (SELECT status_key FROM gold.dim_reconciliation_status
           WHERE status_code = 'SOURCE_GAP'))
    WHERE ({old}) IS DISTINCT FROM ({new})"""


def report(warehouse):
    actual = dict(warehouse.execute(
        """SELECT f.transaction_id, s.status_code
           FROM gold.fact_reconciliation f
           JOIN gold.dim_reconciliation_status s USING (status_key)"""
    ).fetchall())
    for status, count in Counter(actual.values()).most_common():
        print(f"  {status:<22}{count:>6}")
    if EXPECTED.exists():
        with open(EXPECTED, newline="") as file:
            rows = list(csv.DictReader(file))
        correct = sum(
            actual.get(r["transaction_id"]) == r["expected_status"]
            for r in rows)
        print(f"matches expected outcome: {correct} of {len(rows)}")


def load_watermarks(warehouse):
    rows = warehouse.execute(
        """SELECT source_name, last_updated_at, last_record_id
           FROM audit.watermarks
           WHERE pipeline_name = %s""",
        (PIPELINE,),
    ).fetchall()
    return {source: (ts, rec_id) for source, ts, rec_id in rows}


def save_watermark(warehouse, source, last_updated_at, last_record_id, run_id):
    warehouse.execute(
        """INSERT INTO audit.watermarks
             (pipeline_name, source_name, last_updated_at, last_record_id, last_run_id)
           VALUES (%s, %s, %s, %s, %s)
           ON CONFLICT (pipeline_name, source_name) DO UPDATE SET
             last_updated_at = EXCLUDED.last_updated_at,
             last_record_id = EXCLUDED.last_record_id,
             last_run_id = EXCLUDED.last_run_id""",
        (PIPELINE, source, last_updated_at, str(last_record_id), run_id),
    )


def current_bank_state(warehouse):
    ok = warehouse.execute(
        """SELECT coalesce((SELECT status = 'SUCCESS' FROM audit.pipeline_runs
             WHERE pipeline_name = 'bronze_ingestion:raw_bank_settlements'
             ORDER BY started_at DESC LIMIT 1), FALSE)"""
    ).fetchone()[0]
    return "OK" if ok else "FAILED"


def build_worklist(warehouse, marks, bank_state, full=False):
    if full or not marks or "bank_feed_state" not in marks:
        warehouse.execute(WORKLIST_FULL)
        return "full"

    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    def ts(name):
        return marks[name][0] if name in marks else epoch

    q_id = int(marks["silver.quarantine"][1]) if "silver.quarantine" in marks else 0
    feed_changed = marks["bank_feed_state"][1] != bank_state

    warehouse.execute(
        """CREATE TEMP TABLE worklist (transaction_id VARCHAR(50) PRIMARY KEY)
           ON COMMIT DROP"""
    )
    warehouse.execute(
        """INSERT INTO worklist (transaction_id)
           SELECT transaction_id FROM silver.orders WHERE processed_at > %s
           UNION
           SELECT transaction_id FROM silver.payment_attempts WHERE processed_at > %s
           UNION
           SELECT o.transaction_id
           FROM silver.merchant_refunds r
           JOIN silver.orders o USING (order_id)
           WHERE r.processed_at > %s
           UNION
           SELECT a.transaction_id
           FROM silver.gateway_refunds g
           JOIN silver.payment_attempts a USING (attempt_id)
           WHERE g.processed_at > %s
           UNION
           SELECT transaction_id FROM silver.bank_settlements WHERE processed_at > %s
           UNION
           SELECT a.transaction_id
           FROM silver.quarantine q
           JOIN silver.payment_attempts a
             ON a.attempt_id = (q.raw_payload->>'attempt_id')::BIGINT
           WHERE q.quarantine_id > %s AND q.error_code = 'EVENT_CONFLICT'
           UNION
           SELECT f.transaction_id
           FROM gold.fact_reconciliation f
           JOIN gold.dim_reconciliation_status s USING (status_key)
           WHERE s.status_code = 'WAITING' AND f.settlement_due_at <= now()
           ON CONFLICT DO NOTHING""",
        (ts("silver.orders"), ts("silver.payment_attempts"),
         ts("silver.merchant_refunds"), ts("silver.gateway_refunds"),
         ts("silver.bank_settlements"), q_id),
    )
    if feed_changed:
        warehouse.execute(
            """INSERT INTO worklist (transaction_id)
               SELECT f.transaction_id
               FROM gold.fact_reconciliation f
               JOIN gold.dim_reconciliation_status s USING (status_key)
               WHERE s.status_code IN ('SOURCE_GAP', 'OVERDUE')
                 AND f.settlement_count = 0
               ON CONFLICT DO NOTHING"""
        )
    return "selective"


def snapshot_silver_watermarks(warehouse, bank_state, run_id):
    for table in SILVER_TIME_SOURCES:
        max_ts = warehouse.execute(f"SELECT MAX(processed_at) FROM {table}").fetchone()[0]
        if max_ts is not None:
            save_watermark(warehouse, table, max_ts, max_ts.isoformat(), run_id)
    max_q_id = warehouse.execute(
        "SELECT MAX(quarantine_id) FROM silver.quarantine"
    ).fetchone()[0]
    if max_q_id is not None:
        save_watermark(warehouse, "silver.quarantine",
                       datetime.now(timezone.utc), str(max_q_id), run_id)
    save_watermark(warehouse, "bank_feed_state",
                   datetime.now(timezone.utc), bank_state, run_id)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--full", action="store_true",
                        help="ignore watermarks and reconcile all transactions")
    args = parser.parse_args()
    run_id, batch_id = uuid.uuid4(), uuid.uuid4()
    with connect("warehouse") as warehouse:
        warehouse.autocommit = True
        warehouse.execute("SET TIME ZONE 'UTC'")
        warehouse.execute(
            """INSERT INTO audit.pipeline_runs
                 (run_id, pipeline_name, batch_id)
               VALUES (%s, %s, %s)""", (run_id, PIPELINE, batch_id))
        try:
            with warehouse.transaction():
                expired = warehouse.execute(DIM_MERCHANT_EXPIRE).rowcount
                inserted = warehouse.execute(DIM_MERCHANT_INSERT).rowcount
                marks = load_watermarks(warehouse)
                bank_state = current_bank_state(warehouse)
                mode = build_worklist(warehouse, marks, bank_state, full=args.full)
                read = warehouse.execute(EVALUATE).rowcount
                changed = warehouse.execute(HISTORY, (run_id,)).rowcount
                written = warehouse.execute(
                    upsert_sql(), (batch_id,)).rowcount
                snapshot_silver_watermarks(warehouse, bank_state, run_id)
                warehouse.execute(
                    """UPDATE audit.pipeline_runs SET status = 'SUCCESS',
                         finished_at = clock_timestamp(), rows_read = %s,
                         rows_written = %s WHERE run_id = %s""",
                    (read, written, run_id))
        except Exception as error:
            warehouse.execute(
                """UPDATE audit.pipeline_runs SET status = 'FAILED',
                     finished_at = clock_timestamp(), error_message = %s
                   WHERE run_id = %s""", (str(error), run_id))
            raise
        dim_msg = (f" | dim_merchant +{inserted}/expired {expired}"
                   if (inserted or expired) else "")
        print(f"{mode} | evaluated {read}, written {written}, "
              f"status changes {changed}{dim_msg}")
        report(warehouse)


if __name__ == "__main__":
    main()
