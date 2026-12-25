BEGIN;

SET LOCAL lock_timeout = '10s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '60s';

-- Test 1: Failed payment attempt

INSERT INTO gateway.payment_attempts
(
    payment_id,
    transaction_id,
    attempt_number,
    amount_paise,
    payment_method,
    payment_status,
    failure_code,
    failure_reason
)
VALUES
(
    'PAY-001',
    'TX-001',
    1,
    500000,
    'UPI',
    'FAILED',
    'BANK_TIMEOUT',
    'Bank server did not respond'
);


-- Test 2: Successful retry

INSERT INTO gateway.payment_attempts
(
    payment_id,
    transaction_id,
    attempt_number,
    amount_paise,
    payment_method,
    payment_status
)
VALUES
(
    'PAY-002',
    'TX-001',
    2,
    500000,
    'CREDIT_CARD',
    'CAPTURED'
)
RETURNING attempt_id AS aid \gset


-- Verify payment attempts

SELECT
    transaction_id,
    payment_id,
    attempt_number,
    amount_paise / 100.0 AS amount_inr,
    payment_method,
    payment_status
FROM gateway.payment_attempts
WHERE transaction_id = 'TX-001'
ORDER BY attempt_number;


-- Test 3: Duplicate and conflicting events

INSERT INTO gateway.payment_events
(
    event_id,
    attempt_id,
    event_type,
    payload,
    event_time,
    received_at
)
VALUES
(
    'EVT-001',
    :aid,
    'PAYMENT_CAPTURED',
    '{"amount_paise":500000,"method":"CREDIT_CARD"}',
    '2026-12-26 10:02:00+00',
    '2026-12-26 10:03:00+00'
),
(
    'EVT-001',
    :aid,
    'PAYMENT_CAPTURED',
    '{"amount_paise":500000,"method":"CREDIT_CARD"}',
    '2026-12-26 10:02:00+00',
    '2026-12-26 10:04:00+00'
),
(
    'EVT-001',
    :aid,
    'PAYMENT_CAPTURED',
    '{"amount_paise":550000,"method":"CREDIT_CARD"}',
    '2026-12-26 10:02:00+00',
    '2026-12-26 10:05:00+00'
),
(
    'EVT-002',
    :aid,
    'PAYMENT_AUTHORIZED',
    '{"amount_paise":500000,"method":"CREDIT_CARD"}',
    '2026-12-26 10:01:00+00',
    '2026-12-26 10:08:00+00'
);


-- Test 4: Detect event quality issues

SELECT
    event_id,
    COUNT(*) AS total_deliveries,
    COUNT(DISTINCT payload) AS unique_payloads,
    COUNT(*) - COUNT(DISTINCT payload)
        AS duplicate_copies,
    CASE
        WHEN COUNT(DISTINCT payload) > 1
            THEN 'CONFLICTING_EVENT'
        WHEN COUNT(*) > 1
            THEN 'DUPLICATE_EVENT'
        ELSE 'VALID_EVENT'
    END AS event_quality
FROM gateway.payment_events
WHERE attempt_id = :aid
GROUP BY event_id
ORDER BY event_id;


-- Test 5: Calculate event latency

SELECT
    event_id,
    event_type,
    EXTRACT(
        EPOCH FROM (received_at - event_time)
    ) AS latency_seconds
FROM gateway.payment_events
WHERE attempt_id = :aid
ORDER BY received_at;


-- Test 6: Partial refund

INSERT INTO gateway.gateway_refunds
(
    gateway_refund_id,
    refund_reference,
    attempt_id,
    refund_amount_paise,
    refund_status
)
VALUES
(
    'GR-001',
    'REF-001',
    :aid,
    100000,
    'PROCESSED'
);


-- Test 7: Calculate remaining payment value

SELECT
    p.transaction_id,
    p.amount_paise / 100.0 AS captured_amount,
    SUM(r.refund_amount_paise) / 100.0
        AS refunded_amount,
    (
        p.amount_paise - SUM(r.refund_amount_paise)
    ) / 100.0 AS remaining_amount
FROM gateway.payment_attempts p
JOIN gateway.gateway_refunds r
    ON p.attempt_id = r.attempt_id
WHERE p.attempt_id = :aid
AND r.refund_status = 'PROCESSED'
GROUP BY p.attempt_id, p.transaction_id, p.amount_paise;


-- Remove test records

ROLLBACK;