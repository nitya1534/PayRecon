BEGIN;

CREATE SCHEMA IF NOT EXISTS merchant;

-- Customer master table

CREATE TABLE IF NOT EXISTS merchant.customers (
    customer_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    customer_name VARCHAR(150) NOT NULL,

    email VARCHAR(255) NOT NULL UNIQUE,

    city VARCHAR(100),

    created_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP
);


-- Merchant master table

CREATE TABLE IF NOT EXISTS merchant.merchants (
    merchant_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    merchant_name VARCHAR(200) NOT NULL,

    category VARCHAR(100) NOT NULL,

    commission_rate NUMERIC(5,2) NOT NULL
        DEFAULT 2.00,

    is_active BOOLEAN NOT NULL DEFAULT TRUE,

    created_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT chk_commission_rate
        CHECK (commission_rate BETWEEN 0 AND 100)
);


-- Order transaction table

CREATE TABLE IF NOT EXISTS merchant.orders (
    order_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    transaction_id VARCHAR(50) NOT NULL UNIQUE,

    customer_id BIGINT NOT NULL,

    merchant_id BIGINT NOT NULL,

    gross_amount_paise BIGINT NOT NULL,

    fee_amount_paise BIGINT NOT NULL DEFAULT 0,

    currency CHAR(3) NOT NULL DEFAULT 'INR',

    order_status VARCHAR(20) NOT NULL DEFAULT 'PENDING',

    order_date TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    settlement_due_at TIMESTAMPTZ NOT NULL,

    updated_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_order_customer
        FOREIGN KEY (customer_id)
        REFERENCES merchant.customers(customer_id),

    CONSTRAINT fk_order_merchant
        FOREIGN KEY (merchant_id)
        REFERENCES merchant.merchants(merchant_id),

    CONSTRAINT chk_gross_amount
        CHECK (gross_amount_paise > 0),

    CONSTRAINT chk_fee_amount
        CHECK (
            fee_amount_paise >= 0
            AND fee_amount_paise <= gross_amount_paise
        ),

    CONSTRAINT chk_order_status
        CHECK (
            order_status IN (
                'PENDING',
                'CONFIRMED',
                'CANCELLED',
                'COMPLETED'
            )
        ),

    CONSTRAINT chk_settlement_due
        CHECK (settlement_due_at >= order_date),

    CONSTRAINT chk_currency
        CHECK (currency = 'INR')
);


-- Refund transaction table

CREATE TABLE IF NOT EXISTS merchant.refunds (
    refund_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    refund_reference VARCHAR(50) NOT NULL UNIQUE,

    order_id BIGINT NOT NULL,

    refund_amount_paise BIGINT NOT NULL,

    refund_status VARCHAR(20) NOT NULL DEFAULT 'PENDING',

    refund_date TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_refund_order
        FOREIGN KEY (order_id)
        REFERENCES merchant.orders(order_id),

    CONSTRAINT chk_refund_amount
        CHECK (refund_amount_paise > 0),

    CONSTRAINT chk_refund_status
        CHECK (
            refund_status IN (
                'PENDING',
                'PROCESSED',
                'FAILED'
            )
        )
);


-- Automatically maintain update timestamps

CREATE OR REPLACE FUNCTION merchant.set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = clock_timestamp();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;


DROP TRIGGER IF EXISTS trg_customers_updated ON merchant.customers;
CREATE TRIGGER trg_customers_updated
BEFORE UPDATE ON merchant.customers
FOR EACH ROW
EXECUTE FUNCTION merchant.set_updated_at();

DROP TRIGGER IF EXISTS trg_merchants_updated ON merchant.merchants;
CREATE TRIGGER trg_merchants_updated
BEFORE UPDATE ON merchant.merchants
FOR EACH ROW
EXECUTE FUNCTION merchant.set_updated_at();

DROP TRIGGER IF EXISTS trg_orders_updated ON merchant.orders;
CREATE TRIGGER trg_orders_updated
BEFORE UPDATE ON merchant.orders
FOR EACH ROW
EXECUTE FUNCTION merchant.set_updated_at();

DROP TRIGGER IF EXISTS trg_refunds_updated ON merchant.refunds;
CREATE TRIGGER trg_refunds_updated
BEFORE UPDATE ON merchant.refunds
FOR EACH ROW
EXECUTE FUNCTION merchant.set_updated_at();


-- Performance indexes

CREATE INDEX IF NOT EXISTS idx_orders_customer
ON merchant.orders(customer_id);

CREATE INDEX IF NOT EXISTS idx_orders_merchant
ON merchant.orders(merchant_id);

CREATE INDEX IF NOT EXISTS idx_orders_updated
ON merchant.orders(updated_at, order_id);

CREATE INDEX IF NOT EXISTS idx_orders_settlement_due
ON merchant.orders(settlement_due_at);

CREATE INDEX IF NOT EXISTS idx_refunds_order
ON merchant.refunds(order_id);

CREATE INDEX IF NOT EXISTS idx_refunds_updated
ON merchant.refunds(updated_at, refund_id);

COMMIT;