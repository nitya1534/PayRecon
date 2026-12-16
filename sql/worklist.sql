CREATE TEMP TABLE work(txn TEXT PRIMARY KEY);
-- Include IDs actually delivered, including bank-only IDs.
INSERT OR IGNORE INTO work
SELECT b.txn FROM accepted a JOIN bank b ON b.source=a.name WHERE a.accepted_run=:run;
-- Include expected IDs even if the recovered statement contains no payment for them.
INSERT OR IGNORE INTO work
SELECT o.txn FROM accepted a JOIN orders o ON o.batch=a.name WHERE a.accepted_run=:run;
-- A deadline can expire without the arrival of any new files.
INSERT OR IGNORE INTO work
SELECT txn FROM results WHERE status='WAITING' AND due<=:now;
CREATE TEMP TABLE totals AS
SELECT w.txn, COUNT(*) AS n, SUM(b.net) AS net
FROM work w CROSS JOIN bank b ON b.txn=w.txn GROUP BY w.txn;
CREATE UNIQUE INDEX totals_txn ON totals(txn);
