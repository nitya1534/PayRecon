-- Run these read-only queries against a generated payrecon.db.
-- 1. What outcomes did file recovery produce?
SELECT run, previous, current, COUNT(*) AS transaction_count
FROM history WHERE previous='SOURCE_GAP'
GROUP BY run, previous, current ORDER BY run, transaction_count DESC;

-- 2. Which submissions were blocked or recovered?
SELECT run, name, action, details FROM audit
WHERE action <> 'LOADED' ORDER BY run, rowid;

-- 3. How far off are net settlements? Values are in paise.
SELECT txn, expected, received, received-expected AS difference
FROM results WHERE status='NET_MISMATCH' ORDER BY txn LIMIT 20;

-- 4. Did a replay with the same timestamp change the result?
WITH previous_run AS (
    SELECT run,as_of,loaded,result_hash,
           LAG(result_hash) OVER (ORDER BY run) AS previous_hash,
           LAG(as_of) OVER (ORDER BY run) AS previous_time FROM runs
)
SELECT run, loaded, result_hash = previous_hash AS same_output
FROM previous_run WHERE as_of=previous_time;

-- 5. Distinguish a redelivery from different payloads under one event ID.
WITH variants AS (
    SELECT event, txn, gross, refund, COUNT(*) AS copies FROM gateway
    GROUP BY event,txn,gross,refund
)
SELECT event, COUNT(*) AS payload_versions, SUM(copies-1) AS redeliveries
FROM variants GROUP BY event HAVING COUNT(*)>1 OR SUM(copies)>1
ORDER BY payload_versions DESC, event LIMIT 25;
