"""Render a portable, read-only HTML snapshot and full CSV review queue."""
import csv
import json
from pathlib import Path
import sqlite3

TEMPLATE = Path(__file__).with_name("report.html")


def publish(root):
    db = sqlite3.connect(root / "payrecon.db")
    db.row_factory = sqlite3.Row
    try:
        db.execute("BEGIN")
        def rows(sql):
            return [dict(row) for row in db.execute(sql)]

        runs = rows("SELECT * FROM runs ORDER BY run")
        for run in runs:
            run["summary"] = json.loads(run["summary"])
        actions = rows("SELECT * FROM audit WHERE action <> 'LOADED' ORDER BY run,rowid")
        moves = rows("""SELECT run, previous, current, COUNT(*) AS n FROM history
                        WHERE previous IS NOT NULL GROUP BY run,previous,current
                        ORDER BY run,n DESC""")
        queue = db.execute("SELECT * FROM results WHERE status <> 'MATCHED' ORDER BY status,txn")
        preview, counts = [], {}
        with (root / "exceptions.csv").open("w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow([s[0] for s in queue.description])
            for row in queue:
                writer.writerow(row)
                status = row["status"]
                counts[status] = counts.get(status, 0) + 1
                if counts[status] <= 100:
                    preview.append(dict(row))
        data = dict(runs=runs, actions=actions, moves=moves, preview=preview)
        payload = json.dumps(data, ensure_ascii=True).replace("<", r"\u003c")
        output = TEMPLATE.read_text(encoding="utf-8").replace("__PAYLOAD__", payload)
        (root / "report.html").write_text(output, encoding="utf-8")
    finally:
        db.close()
