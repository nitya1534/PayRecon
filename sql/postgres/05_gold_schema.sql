BEGIN;

CREATE SCHEMA IF NOT EXISTS gold;

-- =====================================================
-- 1. DATE DIMENSION
-- =====================================================

CREATE TABLE IF NOT EXISTS gold.dim_date (

    date_key INTEGER PRIMARY KEY,

    full_date DATE NOT NULL UNIQUE,

    day_number SMALLINT NOT NULL,

    day_name VARCHAR(15) NOT NULL,

    month_number SMALLINT NOT NULL,

    month_name VARCHAR(15) NOT NULL,

    quarter_number SMALLINT NOT NULL,

    year_number SMALLINT NOT NULL,

    is_weekend BOOLEAN NOT NULL,

    CHECK (day_number BETWEEN 1 AND 31),

    CHECK (month_number BETWEEN 1 AND 12),

    CHECK (quarter_number BETWEEN 1 AND 4)
);


-- =====================================================
-- 2. MERCHANT DIMENSION (SCD TYPE 2)
-- =====================================================

CREATE TABLE IF NOT EXISTS gold.dim_merchant (

    merchant_key BIGINT
        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    merchant_id BIGINT NOT NULL,

    merchant_name VARCHAR(200) NOT NULL,

    category VARCHAR(100) NOT NULL,

    commission_rate NUMERIC(5,2) NOT NULL,

    is_active BOOLEAN NOT NULL,

    valid_from TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp(),

    valid_to TIMESTAMPTZ,

    is_current BOOLEAN NOT NULL DEFAULT TRUE,

    updated_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp(),

    CHECK (commission_rate BETWEEN 0 AND 100),

    CHECK (is_current = (valid_to IS NULL))
);

-- Idempotent in-place migration from earlier SCD Type 1 schema
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'gold.dim_merchant'::regclass
          AND conname = 'dim_merchant_merchant_id_key'
    ) THEN
        ALTER TABLE gold.dim_merchant
            DROP CONSTRAINT dim_merchant_merchant_id_key;
    END IF;
END $$;

ALTER TABLE gold.dim_merchant
    ADD COLUMN IF NOT EXISTS valid_from TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    ADD COLUMN IF NOT EXISTS valid_to TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS is_current BOOLEAN NOT NULL DEFAULT TRUE;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'gold.dim_merchant'::regclass
          AND conname = 'chk_dim_merchant_current_period'
    ) THEN
        ALTER TABLE gold.dim_merchant
            ADD CONSTRAINT chk_dim_merchant_current_period
            CHECK (is_current = (valid_to IS NULL));
    END IF;
END $$;

CREATE UNIQUE INDEX IF NOT EXISTS uq_dim_merchant_current
ON gold.dim_merchant(merchant_id)
WHERE is_current = TRUE;

CREATE INDEX IF NOT EXISTS idx_dim_merchant_id
ON gold.dim_merchant(merchant_id);


-- =====================================================
-- 3. PAYMENT METHOD DIMENSION
-- =====================================================

CREATE TABLE IF NOT EXISTS gold.dim_payment_method (

    payment_method_key SMALLINT
        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    payment_method VARCHAR(30) NOT NULL UNIQUE,

    payment_category VARCHAR(30) NOT NULL
);


-- =====================================================
-- 4. RECONCILIATION STATUS DIMENSION
-- =====================================================

CREATE TABLE IF NOT EXISTS gold.dim_reconciliation_status (

    status_key SMALLINT
        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    status_code VARCHAR(50) NOT NULL UNIQUE,

    status_description TEXT NOT NULL,

    severity VARCHAR(20) NOT NULL,

    requires_review BOOLEAN NOT NULL,

    is_recoverable BOOLEAN NOT NULL,

    CHECK (
        severity IN (
            'INFO',
            'LOW',
            'MEDIUM',
            'HIGH',
            'CRITICAL'
        )
    )
);


-- =====================================================
-- 5. RECONCILIATION FACT TABLE
-- =====================================================

CREATE TABLE IF NOT EXISTS gold.fact_reconciliation (

    reconciliation_key BIGINT
        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    transaction_id VARCHAR(50) NOT NULL UNIQUE,

    date_key INTEGER
        REFERENCES gold.dim_date(date_key),

    merchant_key BIGINT
        REFERENCES gold.dim_merchant(merchant_key),

    payment_method_key SMALLINT
        REFERENCES gold.dim_payment_method(
            payment_method_key
        ),

    status_key SMALLINT NOT NULL
        REFERENCES gold.dim_reconciliation_status(
            status_key
        ),

    gross_amount_paise BIGINT,

    fee_amount_paise BIGINT,

    refund_amount_paise BIGINT,

    expected_net_paise BIGINT
        GENERATED ALWAYS AS (
            gross_amount_paise
            - fee_amount_paise
            - refund_amount_paise
        ) STORED,

    actual_net_paise BIGINT,

    discrepancy_paise BIGINT
        GENERATED ALWAYS AS (
            gross_amount_paise
            - fee_amount_paise
            - refund_amount_paise
            - actual_net_paise
        ) STORED,

    currency CHAR(3) NOT NULL DEFAULT 'INR',

    payment_attempt_count INTEGER NOT NULL DEFAULT 0,

    settlement_count INTEGER NOT NULL DEFAULT 0,

    settlement_due_at TIMESTAMPTZ,

    settled_at TIMESTAMPTZ,

    is_recovered BOOLEAN NOT NULL DEFAULT FALSE,

    batch_id UUID NOT NULL,

    reconciled_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp(),

    CHECK (currency = 'INR'),

    CHECK (gross_amount_paise >= 0),

    CHECK (fee_amount_paise >= 0),

    CHECK (refund_amount_paise >= 0),

    CHECK (actual_net_paise >= 0),

    CHECK (payment_attempt_count >= 0),

    CHECK (settlement_count >= 0)
);


-- =====================================================
-- 6. PERFORMANCE INDEXES
-- =====================================================

CREATE INDEX IF NOT EXISTS idx_fact_date
ON gold.fact_reconciliation(date_key);

CREATE INDEX IF NOT EXISTS idx_fact_merchant
ON gold.fact_reconciliation(merchant_key);

CREATE INDEX IF NOT EXISTS idx_fact_status
ON gold.fact_reconciliation(status_key);

CREATE INDEX IF NOT EXISTS idx_fact_payment_method
ON gold.fact_reconciliation(payment_method_key);

CREATE INDEX IF NOT EXISTS idx_fact_batch
ON gold.fact_reconciliation(batch_id);

CREATE INDEX IF NOT EXISTS idx_fact_recovered
ON gold.fact_reconciliation(reconciled_at)
WHERE is_recovered = TRUE;


-- =====================================================
-- 7. POPULATE PAYMENT METHOD DIMENSION
-- =====================================================

INSERT INTO gold.dim_payment_method
(
    payment_method,
    payment_category
)
VALUES
    ('UPI', 'INSTANT_PAYMENT'),
    ('CREDIT_CARD', 'CARD'),
    ('DEBIT_CARD', 'CARD'),
    ('NET_BANKING', 'BANKING'),
    ('WALLET', 'DIGITAL_WALLET')
ON CONFLICT (payment_method) DO NOTHING;


-- =====================================================
-- 8. POPULATE STATUS DIMENSION
-- =====================================================

INSERT INTO gold.dim_reconciliation_status
(
    status_code,
    status_description,
    severity,
    requires_review,
    is_recoverable
)
VALUES

('MATCHED',
 'All reconciliation checks passed',
 'INFO', FALSE, FALSE),

('SOURCE_GAP',
 'Required source data unavailable',
 'HIGH', FALSE, TRUE),

('WAITING',
 'Settlement deadline has not passed',
 'INFO', FALSE, FALSE),

('OVERDUE',
 'Settlement missing after deadline',
 'HIGH', TRUE, FALSE),

('NO_ORDER',
 'Merchant order unavailable',
 'HIGH', TRUE, FALSE),

('NO_GATEWAY',
 'Gateway record unavailable',
 'HIGH', TRUE, FALSE),

('EVENT_CONFLICT',
 'Conflicting gateway event payloads',
 'CRITICAL', TRUE, FALSE),

('MULTIPLE_CAPTURES',
 'Multiple payment captures detected',
 'CRITICAL', TRUE, FALSE),

('GROSS_MISMATCH',
 'Merchant and gateway amounts differ',
 'HIGH', TRUE, FALSE),

('REFUND_MISMATCH',
 'Refund amounts differ',
 'HIGH', TRUE, FALSE),

('MULTIPLE_SETTLEMENTS',
 'Multiple bank settlements detected',
 'CRITICAL', TRUE, FALSE),

('NET_MISMATCH',
 'Expected and received settlement amounts differ',
 'HIGH', TRUE, FALSE)
ON CONFLICT (status_code) DO NOTHING;


-- =====================================================
-- 9. POPULATE DATE DIMENSION
-- =====================================================

INSERT INTO gold.dim_date
(
    date_key,
    full_date,
    day_number,
    day_name,
    month_number,
    month_name,
    quarter_number,
    year_number,
    is_weekend
)
SELECT

    TO_CHAR(d, 'YYYYMMDD')::INTEGER,

    d::DATE,

    EXTRACT(DAY FROM d)::SMALLINT,

    TO_CHAR(d, 'FMDay'),

    EXTRACT(MONTH FROM d)::SMALLINT,

    TO_CHAR(d, 'FMMonth'),

    EXTRACT(QUARTER FROM d)::SMALLINT,

    EXTRACT(YEAR FROM d)::SMALLINT,

    EXTRACT(ISODOW FROM d) IN (6, 7)

FROM generate_series(
    TIMESTAMP '2020-01-01',
    TIMESTAMP '2035-12-31',
    INTERVAL '1 day'
) AS dates(d)
ON CONFLICT (date_key) DO NOTHING;


-- =====================================================
-- 10. OVERALL RECONCILIATION SUMMARY
-- =====================================================

CREATE OR REPLACE VIEW gold.vw_reconciliation_summary AS

SELECT

    COUNT(*) AS total_transactions,

    COUNT(*) FILTER (
        WHERE s.status_code = 'MATCHED'
    ) AS matched_transactions,

    COUNT(*) FILTER (
        WHERE s.requires_review
    ) AS review_transactions,

    COUNT(*) FILTER (
        WHERE s.status_code = 'WAITING'
    ) AS waiting_transactions,

    COUNT(*) FILTER (
        WHERE s.status_code = 'SOURCE_GAP'
    ) AS source_gap_transactions,

    COUNT(*) FILTER (
        WHERE f.is_recovered
    ) AS recovered_transactions,

    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE s.status_code = 'MATCHED'
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS reconciliation_rate_pct,

    SUM(f.expected_net_paise) / 100.0
        AS expected_settlement_inr,

    SUM(f.actual_net_paise) / 100.0
        AS actual_settlement_inr,

    COALESCE(
        SUM(ABS(f.discrepancy_paise)) FILTER (
            WHERE s.status_code = 'NET_MISMATCH'
        ),
        0
    ) / 100.0 AS absolute_net_mismatch_inr,

    COALESCE(
        SUM(f.expected_net_paise) FILTER (
            WHERE s.status_code = 'OVERDUE'
        ),
        0
    ) / 100.0 AS overdue_amount_inr

FROM gold.fact_reconciliation f

JOIN gold.dim_reconciliation_status s
    ON f.status_key = s.status_key;


-- =====================================================
-- 11. MERCHANT PERFORMANCE VIEW
-- =====================================================

CREATE OR REPLACE VIEW gold.vw_merchant_performance AS

SELECT

    m.merchant_id,

    COALESCE(m.merchant_name, 'UNKNOWN')
        AS merchant_name,

    m.category,

    COUNT(*) AS total_transactions,

    COUNT(*) FILTER (
        WHERE s.status_code = 'MATCHED'
    ) AS matched_transactions,

    COUNT(*) FILTER (
        WHERE s.requires_review
    ) AS review_transactions,

    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE s.status_code = 'MATCHED'
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS reconciliation_rate_pct,

    SUM(f.gross_amount_paise) / 100.0
        AS gross_order_value_inr,

    SUM(f.actual_net_paise) / 100.0
        AS actual_settlement_inr,

    COALESCE(
        SUM(ABS(f.discrepancy_paise)) FILTER (
            WHERE s.status_code = 'NET_MISMATCH'
        ),
        0
    ) / 100.0 AS absolute_net_mismatch_inr

FROM gold.fact_reconciliation f

LEFT JOIN gold.dim_merchant m
    ON f.merchant_key = m.merchant_key

JOIN gold.dim_reconciliation_status s
    ON f.status_key = s.status_key

GROUP BY
    m.merchant_id,
    m.merchant_name,
    m.category;


-- =====================================================
-- 12. DAILY RECONCILIATION VIEW
-- =====================================================

CREATE OR REPLACE VIEW gold.vw_daily_reconciliation AS

SELECT

    d.full_date,

    d.month_name,

    d.quarter_number,

    d.year_number,

    COUNT(*) AS total_transactions,

    COUNT(*) FILTER (
        WHERE s.status_code = 'MATCHED'
    ) AS matched_transactions,

    COUNT(*) FILTER (
        WHERE s.requires_review
    ) AS review_transactions,

    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE s.status_code = 'MATCHED'
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS reconciliation_rate_pct,

    SUM(f.actual_net_paise) / 100.0
        AS actual_settlement_inr

FROM gold.fact_reconciliation f

LEFT JOIN gold.dim_date d
    ON f.date_key = d.date_key

JOIN gold.dim_reconciliation_status s
    ON f.status_key = s.status_key

GROUP BY
    d.full_date,
    d.month_name,
    d.quarter_number,
    d.year_number;

COMMIT;