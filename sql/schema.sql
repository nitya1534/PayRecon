PRAGMA foreign_keys = ON;
CREATE TABLE IF NOT EXISTS runs (
    run INTEGER PRIMARY KEY, as_of TEXT, repair INTEGER, result_hash TEXT,
    summary TEXT, planned INTEGER, loaded INTEGER, duplicates INTEGER
);
CREATE TABLE IF NOT EXISTS accepted (
    name TEXT PRIMARY KEY, sha256 TEXT NOT NULL, source TEXT NOT NULL,
    accepted_run INTEGER REFERENCES runs, rows INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS audit (
    run INTEGER REFERENCES runs, name TEXT, action TEXT, details TEXT
);
CREATE TABLE IF NOT EXISTS orders (
    txn TEXT PRIMARY KEY, gross INTEGER, fee INTEGER, refund INTEGER, due TEXT, batch TEXT
);
CREATE TABLE IF NOT EXISTS gateway (
    event TEXT, txn TEXT, gross INTEGER, refund INTEGER
);
CREATE INDEX IF NOT EXISTS event_id ON gateway(event);
CREATE TABLE IF NOT EXISTS bank (
    reference TEXT PRIMARY KEY, txn TEXT, net INTEGER, source TEXT
);
CREATE INDEX IF NOT EXISTS bank_txn ON bank(txn);
CREATE TABLE IF NOT EXISTS history (
    txn TEXT, run INTEGER REFERENCES runs, previous TEXT, current TEXT, expected INTEGER,
    received INTEGER, PRIMARY KEY(txn,run)
);
CREATE INDEX IF NOT EXISTS history_run ON history(run);
CREATE TABLE IF NOT EXISTS results (
    txn TEXT PRIMARY KEY, status TEXT, expected INTEGER, received INTEGER,
    gateway_count INTEGER, bank_count INTEGER, due TEXT, batch TEXT
);
CREATE INDEX IF NOT EXISTS bank_source ON bank(source,txn);
CREATE INDEX IF NOT EXISTS order_batch ON orders(batch,txn);
CREATE INDEX IF NOT EXISTS waiting_due ON results(due) WHERE status='WAITING';
CREATE TABLE IF NOT EXISTS work_stats (
    run INTEGER PRIMARY KEY REFERENCES runs, mode TEXT, evaluated INTEGER, late_gap INTEGER
);
