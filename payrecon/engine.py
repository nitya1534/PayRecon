"""One atomic reconciliation run. Source files are never modified."""
import csv
from datetime import datetime
import hashlib
import json
from pathlib import Path
import re
import sqlite3

from .fixtures import FIELDS, digest

SQL = Path(__file__).resolve().parents[1] / "sql"


def timestamp(value):
    instant = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
    if instant.strftime("%Y-%m-%dT%H:%M:%SZ") != value:
        raise ValueError("Use UTC timestamps formatted YYYY-MM-DDTHH:MM:SSZ")
    return value


def records(path, kind):
    fields = FIELDS[kind]
    with path.open(encoding="utf-8", newline="") as stream:
        if kind == "gateway":
            rows = (json.loads(line) for line in stream)
        else:
            rows = csv.DictReader(stream, strict=True)
            if rows.fieldnames != fields:
                raise ValueError("Unexpected CSV header")
        for i, row in enumerate(rows, 1):
            if not isinstance(row, dict) or set(row) != set(fields):
                raise ValueError(f"Unexpected fields at record {i}")
            for key in fields:
                value = row[key]
                if key in ("gross", "net", "refund", "fee"):
                    if not re.fullmatch(r"[0-9]{1,12}", str(value)):
                        raise ValueError(f"Invalid {key} at record {i}")
                    row[key] = int(value)
                elif key == "due":
                    timestamp(str(value))
                elif not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}", value):
                    raise ValueError(f"Invalid {key} at record {i}")
            if kind == "orders" and row["gross"] < row["fee"] + row["refund"]:
                raise ValueError(f"Negative expected net at record {i}")
            yield tuple(row[k] for k in fields) + ((path.name,) if kind == "bank" else ())


def ingest(db, path, item, run):
    """A file must pass integrity, schema and key checks as a unit."""
    if digest(path) != item["sha256"]:
        raise ValueError("SHA-256 mismatch")
    kind = item["kind"]
    width = len(FIELDS[kind]) + int(kind == "bank")
    placeholders = ",".join(["?"] * width)
    cur = db.executemany(f"INSERT INTO {kind} VALUES ({placeholders})", records(path, kind))
    if digest(path) != item["sha256"]:
        raise ValueError("File changed during read")
    db.execute("INSERT INTO accepted VALUES (?,?,?,?,?)",
               (path.name, item["sha256"], path.parent.name, run, cur.rowcount))
    return cur.rowcount


def statements(db, filename, params):
    # executescript would issue an implicit COMMIT before executing our SQL.
    buffer = ""
    for line in (SQL / filename).read_text().splitlines(keepends=True):
        buffer += line
        if sqlite3.complete_statement(buffer):
            db.execute(buffer, params)
            buffer = ""
    if buffer.strip():
        raise ValueError("Incomplete SQL statement")


def run_pipeline(root: Path, as_of: str, repair=True, *, full=False):
    timestamp(as_of)
    manifest = (root / "manifest.json").read_bytes()
    signature = hashlib.sha256(manifest).hexdigest()
    files = json.loads(manifest)["files"]
    names = [item["name"] for item in files]
    if len(names) != len(set(names)) or any(not re.fullmatch(r"[A-Za-z0-9_]+\.(csv|jsonl)", name)
                                            for name in names):
        raise ValueError("Invalid or repeated manifest name")
    if sorted((i["kind"], i["name"]) for i in files if i["kind"] != "bank") != [
            ("gateway", "gateway.jsonl"), ("orders", "orders.csv")]:
        raise ValueError("Expected one orders file and one gateway file")
    planned = [i for i in files if timestamp(i["available"]) <= as_of]
    db = sqlite3.connect(root / "payrecon.db")
    try:
        db.executescript((SQL / "schema.sql").read_text())
        db.execute("BEGIN IMMEDIATE")
        db.execute("CREATE TABLE IF NOT EXISTS config (signature TEXT PRIMARY KEY)")
        old = db.execute("SELECT signature FROM config").fetchone()
        if old and old[0] != signature:
            raise ValueError("Manifest changed. Use a new workspace for different inputs.")
        db.execute("INSERT OR IGNORE INTO config VALUES (?)", (signature,))
        prev = db.execute("SELECT MAX(as_of) FROM runs").fetchone()[0]
        if prev and as_of < prev:
            raise ValueError("Cannot run backwards. Use a fresh workspace.")
        run = db.execute("INSERT INTO runs(as_of,repair,planned) VALUES (?,?,?)",
                         (as_of, int(repair), len(planned))).lastrowid

        def log(name, action, detail):
            db.execute("INSERT INTO audit VALUES (?,?,?,?)", (run, name, action, detail))

        loaded = 0
        for item in planned:
            name = item["name"]
            if db.execute("SELECT 1 FROM accepted WHERE name=?", (name,)).fetchone():
                continue
            for folder in (["inbox", "archive"] if repair else ["inbox"]):
                db.execute("SAVEPOINT stage")
                try:
                    count = ingest(db, root / folder / name, item, run)
                except (ValueError, OSError, csv.Error, sqlite3.IntegrityError) as exc:
                    db.execute("ROLLBACK TO stage")
                    reason = "Missing file" if isinstance(exc, FileNotFoundError) else str(exc)
                    log(name, "REJECTED" if folder == "inbox" else "BLOCKED", folder + " / " + reason)
                else:
                    loaded += 1
                    log(name, "LOADED" if folder == "inbox" else "RESTORED", f"{count:,} verified rows")
                    break
                finally:
                    db.execute("RELEASE stage")
        missing = {i["name"] for i in planned} - {r[0] for r in db.execute("SELECT name FROM accepted")}
        if not {"orders.csv", "gateway.jsonl"}.issubset({r[0] for r in db.execute("SELECT name FROM accepted")}):
            raise ValueError("Core source unavailable. No results published.")
        if db.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 0:
            raise ValueError("Empty orders source")
        bank_files = {i["name"] for i in planned if i["kind"] == "bank"}
        if any(r[0] not in bank_files for r in db.execute("SELECT DISTINCT batch FROM orders")):
            raise ValueError("Orders reference an undeclared bank file")
        params = {"run": run, "now": as_of, "late_gap": int("late.csv" in missing)}
        previous = db.execute("SELECT late_gap, duplicates FROM work_stats JOIN runs USING(run) "
                              "WHERE run=?", (run-1,)).fetchone()
        # The late supplement has no declared partition. A coverage change affects all IDs.
        if full or previous is None or previous[0] != params["late_gap"]:
            mode = "full"
            statements(db, "full.sql", params)
            duplicates = db.execute("SELECT (SELECT COUNT(*) FROM gateway) - COUNT(*) FROM unique_events").fetchone()[0]
        else:
            mode = "selective"
            statements(db, "worklist.sql", params)
            duplicates = previous[1]  # The pinned manifest permits only one immutable gateway file.
        evaluated = db.execute("SELECT COUNT(*) FROM work").fetchone()[0]
        db.execute("INSERT INTO work_stats VALUES (?,?,?,?)", (run, mode, evaluated, params["late_gap"]))
        statements(db, "reconcile.sql", params)
        summary = dict(db.execute("SELECT status,COUNT(*) FROM results GROUP BY status"))
        check = hashlib.sha256()
        for row in db.execute("SELECT * FROM results ORDER BY txn"):
            check.update((json.dumps(row, separators=(",", ":")) + "\n").encode())
        result = check.hexdigest()
        db.execute("UPDATE runs SET result_hash=?,summary=?,loaded=?,duplicates=? WHERE run=?",
                   (result, json.dumps(summary), loaded, duplicates, run))
        db.commit()
        return dict(run=run, mode=mode, evaluated=evaluated, as_of=as_of, summary=summary, duplicates=duplicates, loaded=loaded,
                    missing=sorted(missing), result_hash=result)
    finally:
        db.close()
