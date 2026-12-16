-- A known data gap takes precedence over declaring a settlement overdue.
CREATE TEMP TABLE next_results AS
SELECT k.txn,
    CASE
        WHEN o.txn IS NULL THEN 'NO_ORDER'
        WHEN g.conflict = 1 THEN 'EVENT_CONFLICT'
        WHEN g.txn IS NULL THEN 'NO_GATEWAY'
        WHEN g.n > 1 THEN 'MULTIPLE_CAPTURES'
        WHEN g.gross <> o.gross THEN 'GROSS_MISMATCH'
        WHEN g.refund <> o.refund THEN 'REFUND_MISMATCH'
        WHEN a.name IS NULL OR :late_gap THEN 'SOURCE_GAP'
        WHEN b.txn IS NULL AND :now < o.due THEN 'WAITING'
        WHEN b.txn IS NULL THEN 'OVERDUE'
        WHEN b.n > 1 THEN 'MULTIPLE_SETTLEMENTS'
        WHEN b.net <> o.gross - o.fee - o.refund THEN 'NET_MISMATCH'
        ELSE 'MATCHED'
    END AS status,
    o.gross - o.fee - o.refund AS expected, b.net AS received,
    COALESCE(g.n,0) AS gateway_count, COALESCE(b.n,0) AS bank_count, o.due, o.batch
FROM work k LEFT JOIN orders o USING(txn)
LEFT JOIN gateway_cache g USING(txn) LEFT JOIN totals b USING(txn)
LEFT JOIN accepted a ON a.name=o.batch;

INSERT INTO history
SELECT n.txn, :run, p.status, n.status, n.expected, n.received
FROM next_results n LEFT JOIN results p USING(txn)
WHERE p.status IS NOT n.status OR p.expected IS NOT n.expected OR p.received IS NOT n.received;

DELETE FROM results WHERE txn IN (SELECT txn FROM work);
INSERT INTO results SELECT * FROM next_results;
