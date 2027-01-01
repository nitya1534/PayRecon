BEGIN;

CREATE SCHEMA IF NOT EXISTS gateway;

-- =====================================================
-- 1. PAYMENT ATTEMPTS
-- =====================================================

CREATE TABLE IF NOT EXISTS gateway.payment_attempts (

    attempt_id BIGINT
        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    payment_id VARCHAR(50) NOT NULL UNIQUE,

    transaction_id VARCHAR(50) NOT NULL,

    attempt_number INTEGER NOT NULL,

    amount_paise BIGINT NOT NULL,

    currency CHAR(3) NOT NULL DEFAULT 'INR',

    payment_method VARCHAR(30) NOT NULL,

    payment_status VARCHAR(20)
        NOT NULL DEFAULT 'INITIATED',

    failure_code VARCHAR(50),

    failure_reason TEXT,

    initiated_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uq_transaction_attempt
        UNIQUE (transaction_id, attempt_number),

    CONSTRAINT chk_attempt_number
        CHECK (attempt_number > 0),

    CONSTRAINT chk_payment_amount
        CHECK (amount_paise > 0),

    CONSTRAINT chk_payment_currency
        CHECK (currency = 'INR'),

    CONSTRAINT chk_payment_method
        CHECK (
            payment_method IN (
                'UPI',
                'CREDIT_CARD',
                'DEBIT_CARD',
                'NET_BANKING',
                'WALLET'
            )
        ),

    CONSTRAINT chk_payment_status
        CHECK (
            payment_status IN (
                'INITIATED',
                'AUTHORIZED',
                'CAPTURED',
                'FAILED',
                'CANCELLED'
            )
        ),

    CONSTRAINT chk_failure_code
        CHECK (
            payment_status <> 'FAILED'
            OR failure_code IS NOT NULL
        )
);


-- =====================================================
-- 2. PAYMENT EVENT DELIVERIES
-- =====================================================

CREATE TABLE IF NOT EXISTS gateway.payment_events (

    delivery_id BIGINT
        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    event_id VARCHAR(100) NOT NULL,

    attempt_id BIGINT NOT NULL,

    event_type VARCHAR(40) NOT NULL,

    payload JSONB NOT NULL,

    event_time TIMESTAMPTZ NOT NULL,

    received_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_event_attempt
        FOREIGN KEY (attempt_id)
        REFERENCES gateway.payment_attempts(attempt_id),

    CONSTRAINT chk_event_type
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
        ),

    CONSTRAINT chk_event_payload
        CHECK (jsonb_typeof(payload) = 'object')
);


-- =====================================================
-- 3. GATEWAY REFUNDS
-- =====================================================

CREATE TABLE IF NOT EXISTS gateway.gateway_refunds (

    refund_id BIGINT
        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    gateway_refund_id VARCHAR(50) NOT NULL UNIQUE,

    refund_reference VARCHAR(50) NOT NULL,

    attempt_id BIGINT NOT NULL,

    refund_amount_paise BIGINT NOT NULL,

    refund_status VARCHAR(20)
        NOT NULL DEFAULT 'PENDING',

    failure_reason TEXT,

    created_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_gateway_refund_attempt
        FOREIGN KEY (attempt_id)
        REFERENCES gateway.payment_attempts(attempt_id),

    CONSTRAINT chk_gateway_refund_amount
        CHECK (refund_amount_paise > 0),

    CONSTRAINT chk_gateway_refund_status
        CHECK (
            refund_status IN (
                'PENDING',
                'PROCESSED',
                'FAILED'
            )
        )
);


-- =====================================================
-- 4. AUTOMATIC UPDATE TIMESTAMPS
-- =====================================================

CREATE OR REPLACE FUNCTION gateway.set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = clock_timestamp();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;


DROP TRIGGER IF EXISTS trg_payment_attempts_updated ON gateway.payment_attempts;
CREATE TRIGGER trg_payment_attempts_updated
BEFORE UPDATE ON gateway.payment_attempts
FOR EACH ROW
EXECUTE FUNCTION gateway.set_updated_at();


DROP TRIGGER IF EXISTS trg_gateway_refunds_updated ON gateway.gateway_refunds;
CREATE TRIGGER trg_gateway_refunds_updated
BEFORE UPDATE ON gateway.gateway_refunds
FOR EACH ROW
EXECUTE FUNCTION gateway.set_updated_at();


-- =====================================================
-- 5. PERFORMANCE INDEXES
-- =====================================================

CREATE INDEX IF NOT EXISTS idx_attempts_updated
ON gateway.payment_attempts(updated_at, attempt_id);

CREATE INDEX IF NOT EXISTS idx_captured_transactions
ON gateway.payment_attempts(transaction_id)
WHERE payment_status = 'CAPTURED';

CREATE INDEX IF NOT EXISTS idx_events_event_id
ON gateway.payment_events(event_id);

CREATE INDEX IF NOT EXISTS idx_events_attempt_time
ON gateway.payment_events(attempt_id, event_time);

CREATE INDEX IF NOT EXISTS idx_events_received
ON gateway.payment_events(received_at, delivery_id);

CREATE INDEX IF NOT EXISTS idx_gateway_refund_attempt
ON gateway.gateway_refunds(attempt_id);

CREATE INDEX IF NOT EXISTS idx_gateway_refund_reference
ON gateway.gateway_refunds(refund_reference);

CREATE INDEX IF NOT EXISTS idx_gateway_refunds_updated
ON gateway.gateway_refunds(updated_at, refund_id);

COMMIT;