"""Explain one decision using the actual source rows and committed transitions."""
import sqlite3
from contextlib import closing


def trace(root, txn):
    txn = txn.upper()
    with closing(sqlite3.connect((root / "payrecon.db").resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        current = db.execute("SELECT * FROM results WHERE txn=?", (txn,)).fetchone()
        if current is None:
            raise ValueError("No such ID in this workspace")
        print(f"{txn} | {current['status']} | Money fields in paise")
        for label, sql in [
            ("Merchant", "SELECT gross, fee, refund, due, batch FROM orders WHERE txn=?"),
            ("Gateway including redeliveries", "SELECT event, gross, refund FROM gateway WHERE txn=?"),
            ("Bank", "SELECT reference, net, source FROM bank WHERE txn=?"),
            ("Statement checks", "SELECT run, name, action, details FROM audit "
                                 "WHERE name=(SELECT batch FROM orders WHERE txn=?) ORDER BY run,rowid"),
            ("Decision history", "SELECT run, previous, current, expected, received FROM history "
                                 "WHERE txn=? ORDER BY run")
        ]:
            print(label)
            rows = db.execute(sql, (txn,)).fetchall()
            if not rows:
                print("  No records")
            for row in rows:
                print("  " + " | ".join(f"{k}={row[k]}" for k in row.keys()))
