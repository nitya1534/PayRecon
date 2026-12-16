-- Grain: one row per transaction appearing in ANY of the three sources.
-- Remove identical redeliveries only. Different payloads for one event ID are unsafe.
CREATE TEMP TABLE unique_events AS SELECT DISTINCT event, txn, gross, refund FROM gateway;
CREATE INDEX unique_event_id ON unique_events(event);
CREATE TEMP TABLE gw AS
WITH collisions AS (SELECT event FROM unique_events GROUP BY event HAVING COUNT(*) > 1)
SELECT txn, COUNT(*) AS n, MAX(gross) AS gross, MAX(refund) AS refund,
       MAX(c.event IS NOT NULL) AS conflict
FROM unique_events u LEFT JOIN collisions c USING(event) GROUP BY txn;
CREATE UNIQUE INDEX gw_txn ON gw(txn);
CREATE TEMP TABLE totals AS
SELECT txn, COUNT(*) AS n, SUM(net) AS net FROM bank GROUP BY txn;
CREATE UNIQUE INDEX totals_txn ON totals(txn);

CREATE TEMP TABLE work(txn TEXT PRIMARY KEY);
INSERT INTO work SELECT txn FROM orders UNION SELECT txn FROM gw UNION SELECT txn FROM totals;
DROP TABLE IF EXISTS gateway_cache;
CREATE TABLE gateway_cache AS SELECT * FROM gw;
CREATE UNIQUE INDEX gateway_cache_txn ON gateway_cache(txn);
