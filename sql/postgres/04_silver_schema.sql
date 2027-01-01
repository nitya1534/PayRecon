BEGIN;

CREATE SCHEMA IF NOT EXISTS silver;

-- =====================================================
-- 1. CUSTOMERS
-- =====================================================

CREATE TABLE IF NOT EXISTS silver.customers (

    customer_id BIGINT PRIMARY KEY,

    customer_name VARCHAR(150) NOT NULL,

    email VARCHAR(255) NOT NULL,

    city VARCHAR(100),

    created_at TIMESTAMPTZ NOT NULL,

    source_updated_at TIMESTAMPTZ NOT NULL,

    bronze_id BIGINT NOT NULL
        REFERENCES bronze.raw_customers(bronze_id),

    batch_id UUID NOT NULL,

    processed_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp()
);


-- =====================================================
-- 2. MERCHANTS
-- =====================================================

CREATE TABLE IF NOT EXISTS silver.merchants (

    merchant_id BIGINT PRIMARY KEY,

    merchant_name VARCHAR(200) NOT NULL,

    category VARCHAR(100) NOT NULL,

    commission_rate NUMERIC(5,2) NOT NULL,

    is_active BOOLEAN NOT NULL,

    source_updated_at TIMESTAMPTZ NOT NULL,

    bronze_id BIGINT NOT NULL
        REFERENCES bronze.raw_merchants(bronze_id),

    batch_id UUID NOT NULL,

    processed_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp(),

    CHECK (commission_rate BETWEEN 0 AND 100)
);


-- =====================================================
-- 3. ORDERS
-- =====================================================

CREATE TABLE IF NOT EXISTS silver.orders (

    order_id BIGINT PRIMARY KEY,

    transaction_id VARCHAR(50) NOT NULL UNIQUE,

    customer_id BIGINT NOT NULL,

    merchant_id BIGINT NOT NULL,

    gross_amount_paise BIGINT NOT NULL,

    fee_amount_paise BIGINT NOT NULL,

    currency CHAR(3) NOT NULL,

    order_status VARCHAR(20) NOT NULL,

    order_date TIMESTAMPTZ NOT NULL,

    settlement_due_at TIMESTAMPTZ NOT NULL,

    source_updated_at TIMESTAMPTZ NOT NULL,

    bronze_id BIGINT NOT NULL
        REFERENCES bronze.raw_orders(bronze_id),

    batch_id UUID NOT NULL,

    processed_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp(),

    CHECK (gross_amount_paise > 0),

    CHECK (
        fee_amount_paise >= 0
        AND fee_amount_paise <= gross_amount_paise
    ),

    CHECK (currency = 'INR'),

    CHECK (settlement_due_at >= order_date),

    CHECK (
        order_status IN (
            'PENDING',
            'CONFIRMED',
            'CANCELLED',
            'COMPLETED'
        )
    )
);


-- =====================================================
-- 4. MERCHANT REFUNDS
-- =====================================================

CREATE TABLE IF NOT EXISTS silver.merchant_refunds (

    refund_id BIGINT PRIMARY KEY,

    refund_reference VARCHAR(50) NOT NULL UNIQUE,

    order_id BIGINT NOT NULL,

    refund_amount_paise BIGINT NOT NULL,

    refund_status VARCHAR(20) NOT NULL,

    refund_date TIMESTAMPTZ NOT NULL,

    source_updated_at TIMESTAMPTZ NOT NULL,

    bronze_id BIGINT NOT NULL
        REFERENCES bronze.raw_merchant_refunds(bronze_id),

    batch_id UUID NOT NULL,

    processed_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp(),

    CHECK (refund_amount_paise > 0),

    CHECK (
        refund_status IN (
            'PENDING',
            'PROCESSED',
            'FAILED'
        )
    )
);


-- =====================================================
-- 5. PAYMENT ATTEMPTS
-- =====================================================

CREATE TABLE IF NOT EXISTS silver.payment_attempts (

    attempt_id BIGINT PRIMARY KEY,

    payment_id VARCHAR(50) NOT NULL UNIQUE,

    transaction_id VARCHAR(50) NOT NULL,

    attempt_number INTEGER NOT NULL,

    amount_paise BIGINT NOT NULL,

    currency CHAR(3) NOT NULL,

    payment_method VARCHAR(30) NOT NULL,

    payment_status VARCHAR(20) NOT NULL,

    failure_code VARCHAR(50),

    failure_reason TEXT,

    initiated_at TIMESTAMPTZ NOT NULL,

    source_updated_at TIMESTAMPTZ NOT NULL,

    bronze_id BIGINT NOT NULL
        REFERENCES bronze.raw_payment_attempts(bronze_id),

    batch_id UUID NOT NULL,

    processed_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp(),

    UNIQUE (transaction_id, attempt_number),

    CHECK (amount_paise > 0),

    CHECK (attempt_number > 0),

    CHECK (currency = 'INR'),

    CHECK (
        payment_method IN (
            'UPI',
            'CREDIT_CARD',
            'DEBIT_CARD',
            'NET_BANKING',
            'WALLET'
        )
    ),

    CHECK (
        payment_status IN (
            'INITIATED',
            'AUTHORIZED',
            'CAPTURED',
            'FAILED',
            'CANCELLED'
        )
    ),

    CHECK (
        payment_status <> 'FAILED'
        OR failure_code IS NOT NULL
    )
);


-- =====================================================
-- 6. PAYMENT EVENTS
-- =====================================================

CREATE TABLE IF NOT EXISTS silver.payment_events (

    event_id VARCHAR(100) PRIMARY KEY,

    attempt_id BIGINT NOT NULL,

    event_type VARCHAR(40) NOT NULL,

    payload JSONB NOT NULL,

    event_time TIMESTAMPTZ NOT NULL,

    received_at TIMESTAMPTZ NOT NULL,

    latency_seconds NUMERIC GENERATED ALWAYS AS (
        EXTRACT(EPOCH FROM (received_at - event_time))
    ) STORED,

    bronze_id BIGINT NOT NULL
        REFERENCES bronze.raw_payment_events(bronze_id),

    batch_id UUID NOT NULL,

    processed_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp(),

    CHECK (jsonb_typeof(payload) = 'object'),

    CHECK (
        event_type IN (
            'PAYMENT_INITIATED',
            'PAYMENT_AUTHORIZED',
            'PAYMENT_CAPTURED',
            'PAYMENT_FAILED',
            'PAYMENT_CANCELLED',
            'REFUND_INITIATED',
            'REFUND_PROCESSED',
            'REFUND_FAILED'
        )
    )
);


-- =====================================================
-- 7. GATEWAY REFUNDS
-- =====================================================

CREATE TABLE IF NOT EXISTS silver.gateway_refunds (

    refund_id BIGINT PRIMARY KEY,

    gateway_refund_id VARCHAR(50) NOT NULL UNIQUE,

    refund_reference VARCHAR(50) NOT NULL,

    attempt_id BIGINT NOT NULL,

    refund_amount_paise BIGINT NOT NULL,

    refund_status VARCHAR(20) NOT NULL,

    failure_reason TEXT,

    created_at TIMESTAMPTZ NOT NULL,

    source_updated_at TIMESTAMPTZ NOT NULL,

    bronze_id BIGINT NOT NULL
        REFERENCES bronze.raw_gateway_refunds(bronze_id),

    batch_id UUID NOT NULL,

    processed_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp(),

    CHECK (refund_amount_paise > 0),

    CHECK (
        refund_status IN (
            'PENDING',
            'PROCESSED',
            'FAILED'
        )
    )
);


-- =====================================================
-- 8. BANK SETTLEMENTS
-- =====================================================

CREATE TABLE IF NOT EXISTS silver.bank_settlements (

    settlement_reference VARCHAR(100) PRIMARY KEY,

    transaction_id VARCHAR(50) NOT NULL,

    net_amount_paise BIGINT NOT NULL,

    currency CHAR(3) NOT NULL,

    settlement_date TIMESTAMPTZ NOT NULL,

    source_file TEXT NOT NULL,

    bronze_id BIGINT NOT NULL
        REFERENCES bronze.raw_bank_settlements(bronze_id),

    batch_id UUID NOT NULL,

    processed_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp(),

    CHECK (net_amount_paise >= 0),

    CHECK (currency = 'INR')
);


-- =====================================================
-- 9. QUARANTINE TABLE
-- =====================================================

CREATE TABLE IF NOT EXISTS silver.quarantine (

    quarantine_id BIGINT
        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    source_system VARCHAR(50) NOT NULL,

    source_table VARCHAR(100) NOT NULL,

    bronze_id BIGINT NOT NULL,

    batch_id UUID NOT NULL,

    raw_payload JSONB NOT NULL,

    error_code VARCHAR(100) NOT NULL,

    error_description TEXT NOT NULL,

    severity VARCHAR(20) NOT NULL,

    retry_count INTEGER NOT NULL DEFAULT 0,

    resolution_status VARCHAR(20)
        NOT NULL DEFAULT 'OPEN',

    quarantined_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp(),

    resolved_at TIMESTAMPTZ,

    UNIQUE (source_table, bronze_id, error_code),

    CHECK (retry_count >= 0),

    CHECK (
        severity IN (
            'LOW',
            'MEDIUM',
            'HIGH',
            'CRITICAL'
        )
    ),

    CHECK (
        resolution_status IN (
            'OPEN',
            'RETRYING',
            'RESOLVED',
            'MANUAL_REVIEW'
        )
    ),

    CHECK (
        (resolution_status = 'RESOLVED')
        = (resolved_at IS NOT NULL)
    )
);


-- =====================================================
-- 10. PERFORMANCE INDEXES
-- =====================================================

CREATE INDEX IF NOT EXISTS idx_silver_orders_customer
ON silver.orders(customer_id);

CREATE INDEX IF NOT EXISTS idx_silver_orders_merchant
ON silver.orders(merchant_id);

CREATE INDEX IF NOT EXISTS idx_silver_orders_due
ON silver.orders(settlement_due_at);

CREATE INDEX IF NOT EXISTS idx_silver_merchant_refund_order
ON silver.merchant_refunds(order_id);

CREATE INDEX IF NOT EXISTS idx_silver_captured_payments
ON silver.payment_attempts(transaction_id)
WHERE payment_status = 'CAPTURED';

CREATE INDEX IF NOT EXISTS idx_silver_events_attempt
ON silver.payment_events(attempt_id, event_time);

CREATE INDEX IF NOT EXISTS idx_silver_gateway_refund_attempt
ON silver.gateway_refunds(attempt_id);

CREATE INDEX IF NOT EXISTS idx_silver_gateway_refund_reference
ON silver.gateway_refunds(refund_reference);

CREATE INDEX IF NOT EXISTS idx_silver_bank_transaction
ON silver.bank_settlements(transaction_id);

CREATE INDEX IF NOT EXISTS idx_silver_quarantine_open
ON silver.quarantine(quarantined_at)
WHERE resolution_status = 'OPEN';

CREATE INDEX IF NOT EXISTS idx_silver_quarantine_batch
ON silver.quarantine(batch_id);

COMMIT;