"""Reconcile Silver records and load the Gold star schema."""
import csv
import uuid
from collections import Counter
from pathlib import Path

from db import connect

EXPECTED = (Path(__file__).resolve().parents[1]
            / "data" / "generated" / "expected_outcomes.csv")

DIM_MERCHANT = """
INSERT INTO gold.dim_merchant AS d
  (merchant_id, merchant_name, category, commission_rate, is_active)
SELECT merchant_id, merchant_name, category, commission_rate, is_active
FROM silver.merchants
ON CONFLICT (merchant_id) DO UPDATE SET
  merchant_name = EXCLUDED.merchant_name, category = EXCLUDED.category,
  commission_rate = EXCLUDED.commission_rate,
  is_active = EXCLUDED.is_active, updated_at = clock_timestamp()
WHERE (d.merchant_name, d.category, d.commission_rate, d.is_active)
  IS DISTINCT FROM (EXCLUDED.merchant_name, EXCLUDED.category,
                    EXCLUDED.commission_rate, EXCLUDED.is_active)
"""

# One row per transaction ID seen by any of the three parties.
EVALUATE = """
CREATE TEMP TABLE result ON COMMIT DROP AS
WITH ids AS (
  SELECT transaction_id FROM silver.orders
  UNION SELECT transaction_id FROM silver.payment_attempts
  UNION SELECT transaction_id FROM silver.bank_settlements
),
attempts AS (
  SELECT transaction_id, count(*) AS attempts,
    count(*) FILTER (WHERE payment_status = 'CAPTURED') AS captures,
    max(amount_paise) FILTER (WHERE payment_status = 'CAPTURED') AS captured,
    (array_agg(payment_method ORDER BY
       (payment_status = 'CAPTURED') DESC, attempt_number))[1] AS method
  FROM silver.payment_attempts GROUP BY transaction_id
),
merchant_refunds AS (
  SELECT order_id, sum(refund_amount_paise) AS amount
  FROM silver.merchant_refunds WHERE refund_status = 'PROCESSED'
  GROUP BY order_id
),
gateway_refunds AS (
  SELECT a.transaction_id, sum(g.refund_amount_paise) AS amount
  FROM silver.gateway_refunds g
  JOIN silver.payment_attempts a USING (attempt_id)
  WHERE g.refund_status = 'PROCESSED' GROUP BY a.transaction_id
),
bank AS (
  SELECT transaction_id, count(*) AS settlements,
    sum(net_amount_paise) AS net, min(settlement_date) AS settled_at
  FROM silver.bank_settlements GROUP BY transaction_id
),
conflicts AS (
  SELECT DISTINCT a.transaction_id
  FROM silver.quarantine q
  JOIN silver.payment_attempts a
    ON a.attempt_id = (q.raw_payload->>'attempt_id')::BIGINT
  WHERE q.error_code = 'EVENT_CONFLICT'
    AND q.resolution_status <> 'RESOLVED'
),
feed AS (  -- did the latest bank file load succeed?
  SELECT coalesce((SELECT status = 'SUCCESS' FROM audit.pipeline_runs
    WHERE pipeline_name = 'bronze_ingestion:raw_bank_settlements'
    ORDER BY started_at DESC LIMIT 1), FALSE) AS bank_ok
)
SELECT i.transaction_id,
  to_char(o.order_date, 'YYYYMMDD')::INTEGER AS date_key,
  m.merchant_key, p.payment_method_key,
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
FROM ids i
CROSS JOIN feed
LEFT JOIN silver.orders o USING (transaction_id)
LEFT JOIN attempts a USING (transaction_id)
LEFT JOIN merchant_refunds mr ON mr.order_id = o.order_id
LEFT JOIN gateway_refunds gr USING (transaction_id)
LEFT JOIN bank b USING (transaction_id)
LEFT JOIN conflicts c USING (transaction_id)
LEFT JOIN gold.dim_merchant m ON m.merchant_id = o.merchant_id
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


def main():
    run_id, batch_id = uuid.uuid4(), uuid.uuid4()
    with connect("warehouse") as warehouse:
        warehouse.autocommit = True
        warehouse.execute("SET TIME ZONE 'UTC'")
        warehouse.execute(
            """INSERT INTO audit.pipeline_runs
                 (run_id, pipeline_name, batch_id)
               VALUES (%s, 'reconciliation', %s)""", (run_id, batch_id))
        try:
            with warehouse.transaction():
                warehouse.execute(DIM_MERCHANT)
                read = warehouse.execute(EVALUATE).rowcount
                changed = warehouse.execute(HISTORY, (run_id,)).rowcount
                written = warehouse.execute(
                    upsert_sql(), (batch_id,)).rowcount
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
        print(f"evaluated {read}, written {written}, "
              f"status changes {changed}")
        report(warehouse)


if __name__ == "__main__":
    main()
