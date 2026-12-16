"""Synthetic source simulator. The reconciliation engine never reads these rules."""
import csv
import hashlib
import json
import random
import shutil
from pathlib import Path

START = "2026-01-10T12:00:00Z"
LATER = "2026-01-10T18:00:00Z"
NEXT_DAY = "2026-01-11T12:00:00Z"
FIELDS = {
    "orders": ["txn", "gross", "fee", "refund", "due", "batch"],
    "gateway": ["event", "txn", "gross", "refund"],
    "bank": ["reference", "txn", "net"],
}


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def make_sources(root: Path, rows=10000, seed=42):
    if rows < 1000 or rows > 1000000:
        raise ValueError("Choose between 1000 and 1000000 keys")
    root.mkdir(parents=True, exist_ok=False)
    archive, inbox = root / "archive", root / "inbox"
    archive.mkdir()
    inbox.mkdir()
    rng = random.Random(seed)
    writers, streams, sources = {}, {}, []
    try:
        for name in ["orders", "gateway"] + [f"bank_{i:02}" for i in range(20)] + ["late"]:
            kind = name if name in ("orders", "gateway") else "bank"
            filename = name + (".jsonl" if kind == "gateway" else ".csv")
            sources.append(dict(name=filename, kind=kind, available=LATER if name == "late" else START))
            stream = (archive / filename).open("w", newline="", encoding="utf-8")
            streams[name] = stream
            if kind != "gateway":
                writers[name] = csv.writer(stream)
                writers[name].writerow(FIELDS[kind])
        for i in range(rows):
            txn, slot = f"TX-{i+1:07d}", i % 1000
            batch = f"bank_{i % 20:02}"
            gross = rng.randint(100, 12000) * 100
            fee = gross * 2 // 100
            refund = gross // 4 if i % 7 == 0 or slot in (39, 40) else 0
            net = gross - fee - refund
            due = NEXT_DAY if 22 <= slot <= 30 else "2026-01-10T08:00:00Z"
            if slot != 43:  # Bank-only transaction
                writers["orders"].writerow([txn, gross, fee, refund, due, batch + ".csv"])
            if slot not in (31, 32, 33, 34, 43):
                event = dict(event=f"E{i}", txn=txn, gross=gross + (100 if slot in (41, 42) else 0),
                             refund=refund + (500 if slot in (39, 40) else 0))
                events = [event]
                if i % 13 == 0:
                    events.append(event)  # Redelivery
                if slot in (35, 36):
                    events.append(dict(event, gross=gross + 250))  # ID collision
                if slot in (37, 38):
                    events.append(dict(event, event=f"EX{i}"))  # Distinct ID
                for item in events:
                    streams["gateway"].write(json.dumps(item) + "\n")
            if 16 <= slot <= 25:
                continue
            writer = writers["late" if 26 <= slot <= 30 else batch]
            writer.writerow([f"B{i}", txn, net - (1500 if 1 <= slot <= 10 else 0)])
            if 11 <= slot <= 15:
                writer.writerow([f"BX{i}", txn, net])
    finally:
        for stream in streams.values():
            stream.close()
    for item in sources:
        name = item["name"]
        item["sha256"] = digest(archive / name)
        if name == "bank_18.csv":
            continue
        shutil.copyfile(archive / name, inbox / name)
    (inbox / "bank_19.csv").write_text("reference,txn,unknown\nBAD,TX-0000020,200\n")
    (root / "manifest.json").write_text(json.dumps(dict(seed=seed, keys=rows, files=sources), indent=2))
