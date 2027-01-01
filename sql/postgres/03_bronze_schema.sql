BEGIN;

CREATE SCHEMA IF NOT EXISTS bronze;

-- =====================================================
-- 1. RAW CUSTOMERS
-- =====================================================

CREATE TABLE IF NOT EXISTS bronze.raw_customers (

    bronze_id BIGINT
        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    source_system VARCHAR(50) NOT NULL,

    source_record_id VARCHAR(150) NOT NULL,

    source_version VARCHAR(150) NOT NULL,

    batch_id UUID NOT NULL,

    raw_payload JSONB NOT NULL,

    source_updated_at TIMESTAMPTZ,

    ingested_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp(),

    record_hash VARCHAR(64) NOT NULL,

    source_file TEXT,

    operation_type VARCHAR(10) NOT NULL
        DEFAULT 'SNAPSHOT',

    CONSTRAINT chk_operation_type
        CHECK (
            operation_type IN (
                'INSERT',
                'UPDATE',
                'DELETE',
                'SNAPSHOT'
            )
        ),

    CONSTRAINT chk_record_hash
        CHECK (
            record_hash ~ '^[a-f0-9]{64}$'
        ),

    CONSTRAINT uq_source_version
        UNIQUE (
            source_system,
            source_record_id,
            source_version
        )
);


-- =====================================================
-- 2. RAW MERCHANTS
-- =====================================================

CREATE TABLE IF NOT EXISTS bronze.raw_merchants (
    LIKE bronze.raw_customers INCLUDING ALL
);


-- =====================================================
-- 3. RAW ORDERS
-- =====================================================

CREATE TABLE IF NOT EXISTS bronze.raw_orders (
    LIKE bronze.raw_customers INCLUDING ALL
);


-- =====================================================
-- 4. RAW MERCHANT REFUNDS
-- =====================================================

CREATE TABLE IF NOT EXISTS bronze.raw_merchant_refunds (
    LIKE bronze.raw_customers INCLUDING ALL
);


-- =====================================================
-- 5. RAW PAYMENT ATTEMPTS
-- =====================================================

CREATE TABLE IF NOT EXISTS bronze.raw_payment_attempts (
    LIKE bronze.raw_customers INCLUDING ALL
);


-- =====================================================
-- 6. RAW PAYMENT EVENTS
-- =====================================================

CREATE TABLE IF NOT EXISTS bronze.raw_payment_events (
    LIKE bronze.raw_customers INCLUDING ALL
);


-- =====================================================
-- 7. RAW GATEWAY REFUNDS
-- =====================================================

CREATE TABLE IF NOT EXISTS bronze.raw_gateway_refunds (
    LIKE bronze.raw_customers INCLUDING ALL
);


-- =====================================================
-- 8. RAW BANK SETTLEMENTS
-- =====================================================

CREATE TABLE IF NOT EXISTS bronze.raw_bank_settlements (
    LIKE bronze.raw_customers INCLUDING ALL
);


-- =====================================================
-- 9. BATCH LOOKUP INDEXES
-- =====================================================

CREATE INDEX IF NOT EXISTS idx_raw_customers_batch
ON bronze.raw_customers(batch_id);

CREATE INDEX IF NOT EXISTS idx_raw_merchants_batch
ON bronze.raw_merchants(batch_id);

CREATE INDEX IF NOT EXISTS idx_raw_orders_batch
ON bronze.raw_orders(batch_id);

CREATE INDEX IF NOT EXISTS idx_raw_merchant_refunds_batch
ON bronze.raw_merchant_refunds(batch_id);

CREATE INDEX IF NOT EXISTS idx_raw_payment_attempts_batch
ON bronze.raw_payment_attempts(batch_id);

CREATE INDEX IF NOT EXISTS idx_raw_payment_events_batch
ON bronze.raw_payment_events(batch_id);

CREATE INDEX IF NOT EXISTS idx_raw_gateway_refunds_batch
ON bronze.raw_gateway_refunds(batch_id);

CREATE INDEX IF NOT EXISTS idx_raw_bank_settlements_batch
ON bronze.raw_bank_settlements(batch_id);


-- =====================================================
-- 10. INGESTION TIME INDEXES
-- =====================================================

CREATE INDEX IF NOT EXISTS idx_raw_customers_ingested
ON bronze.raw_customers(ingested_at);

CREATE INDEX IF NOT EXISTS idx_raw_merchants_ingested
ON bronze.raw_merchants(ingested_at);

CREATE INDEX IF NOT EXISTS idx_raw_orders_ingested
ON bronze.raw_orders(ingested_at);

CREATE INDEX IF NOT EXISTS idx_raw_merchant_refunds_ingested
ON bronze.raw_merchant_refunds(ingested_at);

CREATE INDEX IF NOT EXISTS idx_raw_payment_attempts_ingested
ON bronze.raw_payment_attempts(ingested_at);

CREATE INDEX IF NOT EXISTS idx_raw_payment_events_ingested
ON bronze.raw_payment_events(ingested_at);

CREATE INDEX IF NOT EXISTS idx_raw_gateway_refunds_ingested
ON bronze.raw_gateway_refunds(ingested_at);

CREATE INDEX IF NOT EXISTS idx_raw_bank_settlements_ingested
ON bronze.raw_bank_settlements(ingested_at);

COMMIT;