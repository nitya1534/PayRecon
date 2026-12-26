"""Generate synthetic merchant, gateway and bank data with known failures."""
import argparse
import csv
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

from psycopg.types.json import Jsonb

from db import connect

OUTPUT = Path(__file__).resolve().parents[1] / "data" / "generated"

# scenario: (share of transactions, expected reconciliation status)
SCENARIOS = {
    "clean": (0.77, "MATCHED"),
    "retry_then_success": (0.04, "MATCHED"),
    "duplicate_event": (0.03, "MATCHED"),
    "late_event": (0.02, "MATCHED"),
    "refund": (0.03, "MATCHED"),
    "waiting": (0.02, "WAITING"),
    "overdue": (0.02, "OVERDUE"),
    "net_mismatch": (0.02, "NET_MISMATCH"),
    "gross_mismatch": (0.01, "GROSS_MISMATCH"),
    "refund_mismatch": (0.01, "REFUND_MISMATCH"),
    "multiple_captures": (0.01, "MULTIPLE_CAPTURES"),
    "multiple_settlements": (0.01, "MULTIPLE_SETTLEMENTS"),
    "event_conflict": (0.005, "EVENT_CONFLICT"),
    "no_gateway": (0.005, "NO_GATEWAY"),
}
METHODS = ["UPI", "CREDIT_CARD", "DEBIT_CARD", "NET_BANKING", "WALLET"]
CITIES = ["Raipur", "Bengaluru", "Mumbai", "Pune", "Delhi", "Hyderabad"]
CATEGORIES = ["Electronics", "Fashion", "Grocery", "Travel", "Food"]


def insert(conn, table, columns, rows):
    if not rows:
        return
    marks = ", ".join(["%s"] * len(columns))
    with conn.cursor() as cur:
        cur.executemany(
            f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({marks})", rows
        )


def lookup(conn, query):
    return dict(conn.execute(query).fetchall())


def prepare(merchant, gateway, reset):
    if reset:
        merchant.execute(
            "TRUNCATE merchant.refunds, merchant.orders, merchant.customers, "
            "merchant.merchants RESTART IDENTITY"
        )
        gateway.execute(
            "TRUNCATE gateway.gateway_refunds, gateway.payment_events, "
            "gateway.payment_attempts RESTART IDENTITY"
        )
        return
    for conn, table in [
        (merchant, "merchant.customers"),
        (merchant, "merchant.merchants"),
        (gateway, "gateway.payment_attempts"),
    ]:
        if conn.execute(f"SELECT EXISTS (SELECT 1 FROM {table})").fetchone()[0]:
            raise SystemExit(f"{table} already has data. Use --reset to replace it.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--orders", type=int, default=10_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--reset", action="store_true",
        help="DELETE all merchant and gateway rows first",
    )
    args = parser.parse_args()
    if args.orders < 200:
        parser.error("--orders must be at least 200 so every scenario appears")

    rng = random.Random(args.seed)
    now = datetime.now(timezone.utc)

    scenarios = []
    for name, (share, _) in SCENARIOS.items():
        if name != "clean":
            scenarios += [name] * round(args.orders * share)
    scenarios += ["clean"] * (args.orders - len(scenarios))
    rng.shuffle(scenarios)

    with connect("merchant") as merchant, connect("gateway") as gateway:
        prepare(merchant, gateway, args.reset)

        insert(merchant, "merchant.customers", ["customer_name", "email", "city"], [
            (f"Customer {i}", f"customer{i}@example.com", rng.choice(CITIES))
            for i in range(1, max(args.orders // 10, 1) + 1)
        ])
        insert(merchant, "merchant.merchants",
               ["merchant_name", "category", "commission_rate"], [
                   (f"Merchant {i}", rng.choice(CATEGORIES),
                    rng.choice([1.5, 2.0, 2.5]))
                   for i in range(1, 101)
               ])
        customers = list(lookup(
            merchant, "SELECT customer_id, email FROM merchant.customers"))
        rates = lookup(
            merchant, "SELECT merchant_id, commission_rate FROM merchant.merchants")
        merchant_ids = list(rates)

        orders, records = [], []
        for number, scenario in enumerate(scenarios, 1):
            txn = f"TXN{number:08d}"
            gross = rng.randrange(10_000, 1_000_000, 100)
            merchant_id = rng.choice(merchant_ids)
            fee = round(gross * float(rates[merchant_id]) / 100)
            if scenario == "waiting":
                ordered = now - timedelta(hours=rng.randint(1, 12))
            else:
                ordered = now - timedelta(days=rng.randint(4, 30))
            orders.append((txn, rng.choice(customers), merchant_id, gross, fee,
                           "CONFIRMED", ordered, ordered + timedelta(days=2)))
            records.append((txn, scenario, gross, fee, ordered))

        insert(merchant, "merchant.orders", [
            "transaction_id", "customer_id", "merchant_id", "gross_amount_paise",
            "fee_amount_paise", "order_status", "order_date", "settlement_due_at",
        ], orders)
        order_ids = lookup(
            merchant, "SELECT transaction_id, order_id FROM merchant.orders")

        attempts, planned_events = [], []
        merchant_refunds, planned_refunds, settlements = [], [], []
        for txn, scenario, gross, fee, ordered in records:
            refund = gross // 4 if scenario in ("refund", "refund_mismatch") else 0

            statuses = ["CAPTURED"]
            if scenario == "retry_then_success":
                statuses = ["FAILED", "CAPTURED"]
            elif scenario == "multiple_captures":
                statuses = ["CAPTURED", "CAPTURED"]
            elif scenario == "no_gateway":
                statuses = []

            amount = gross + 500 if scenario == "gross_mismatch" else gross
            method = rng.choice(METHODS)
            for attempt_no, status in enumerate(statuses, 1):
                payment_id = f"PAY-{txn}-{attempt_no}"
                started = ordered + timedelta(minutes=attempt_no)
                attempts.append((
                    payment_id, txn, attempt_no, amount, method, status,
                    "BANK_TIMEOUT" if status == "FAILED" else None, started,
                ))
                happened = started + timedelta(seconds=5)
                delay = timedelta(hours=6 if scenario == "late_event" else 0,
                                  seconds=2)
                payload = {"payment_id": payment_id, "transaction_id": txn,
                           "amount_paise": amount, "status": status}
                event = (f"EVT-{payment_id}", payment_id, f"PAYMENT_{status}",
                         payload, happened, happened + delay)
                planned_events.append(event)
                if scenario == "duplicate_event":
                    planned_events.append(event)
                elif scenario == "event_conflict":
                    changed = {**payload, "amount_paise": amount + 100}
                    planned_events.append(event[:3] + (changed,) + event[4:])

            if refund:
                reference = f"RFD-{txn}"
                when = ordered + timedelta(hours=1)
                merchant_refunds.append(
                    (reference, order_ids[txn], refund, "PROCESSED", when))
                other = refund - 100 if scenario == "refund_mismatch" else refund
                planned_refunds.append(
                    (reference, f"PAY-{txn}-1", other, when))

            net = gross - fee - refund
            if scenario == "net_mismatch":
                net -= 1_000
            copies = 0 if scenario in ("waiting", "overdue") else 1
            if scenario == "multiple_settlements":
                copies = 2
            for copy in range(1, copies + 1):
                settlements.append((f"SET-{txn}-{copy}", txn, net, "INR",
                                    (ordered + timedelta(days=1)).isoformat()))

        insert(merchant, "merchant.refunds", [
            "refund_reference", "order_id", "refund_amount_paise",
            "refund_status", "refund_date",
        ], merchant_refunds)
        insert(gateway, "gateway.payment_attempts", [
            "payment_id", "transaction_id", "attempt_number", "amount_paise",
            "payment_method", "payment_status", "failure_code", "initiated_at",
        ], attempts)
        attempt_ids = lookup(
            gateway, "SELECT payment_id, attempt_id FROM gateway.payment_attempts")
        insert(gateway, "gateway.payment_events", [
            "event_id", "attempt_id", "event_type", "payload",
            "event_time", "received_at",
        ], [(e[0], attempt_ids[e[1]], e[2], Jsonb(e[3]), e[4], e[5])
            for e in planned_events])
        insert(gateway, "gateway.gateway_refunds", [
            "gateway_refund_id", "refund_reference", "attempt_id",
            "refund_amount_paise", "refund_status", "created_at",
        ], [(f"GW-{ref}", ref, attempt_ids[pay], amt, "PROCESSED", when)
            for ref, pay, amt, when in planned_refunds])

        OUTPUT.mkdir(parents=True, exist_ok=True)
        with open(OUTPUT / "bank_settlements.csv", "w", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(["settlement_reference", "transaction_id",
                             "net_amount_paise", "currency", "settlement_date"])
            writer.writerows(settlements)
        with open(OUTPUT / "expected_outcomes.csv", "w", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(["transaction_id", "scenario", "expected_status"])
            writer.writerows(
                (r[0], r[1], SCENARIOS[r[1]][1]) for r in records)

    print(f"orders: {len(orders)}")
    print(f"payment attempts: {len(attempts)}")
    print(f"event deliveries: {len(planned_events)}")
    print(f"merchant refunds: {len(merchant_refunds)}")
    print(f"bank settlements: {len(settlements)}")


if __name__ == "__main__":
    main()
