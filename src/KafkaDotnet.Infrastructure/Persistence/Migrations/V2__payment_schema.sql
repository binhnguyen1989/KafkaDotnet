-- ============================================================
-- V2__payment_schema.sql
-- ============================================================

-- ── Payments ──────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS payments (
    id                   UUID          PRIMARY KEY,
    order_id             VARCHAR(100)  NOT NULL,
    customer_id          VARCHAR(100)  NOT NULL,
    amount               NUMERIC(18,2) NOT NULL,
    currency             VARCHAR(3)    NOT NULL DEFAULT 'USD',
    status               VARCHAR(50)   NOT NULL DEFAULT 'Pending',
    gateway_reference    VARCHAR(200),
    failure_reason       TEXT,
    failure_code         VARCHAR(100),
    attempt_count        INT           NOT NULL DEFAULT 0,
    -- PaymentMethod (owned value object — stored as flat columns)
    method_type          VARCHAR(50)   NOT NULL,
    method_last4         VARCHAR(4),
    method_expiry_month  VARCHAR(2),
    method_expiry_year   VARCHAR(4),
    method_token         VARCHAR(500)  NOT NULL,
    created_at           TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ,
    version              INT           NOT NULL DEFAULT 0
);

CREATE INDEX ix_payments_order_id    ON payments(order_id);
CREATE INDEX ix_payments_customer_id ON payments(customer_id);
CREATE INDEX ix_payments_status      ON payments(status);

-- ── Inventory reservations (needed for rollback on payment failure) ─────────────

CREATE TABLE IF NOT EXISTS inventory_reservations (
    id          UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id    VARCHAR(100) NOT NULL,
    product_id  VARCHAR(100) NOT NULL,
    quantity    INT          NOT NULL CHECK (quantity > 0),
    reserved_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    released_at TIMESTAMPTZ
);

CREATE INDEX ix_inventory_reservations_order_id ON inventory_reservations(order_id);
CREATE UNIQUE INDEX ux_inventory_reservations_order_product
    ON inventory_reservations(order_id, product_id)
    WHERE released_at IS NULL;

-- ── Enable CDC for payments table ─────────────────────────────────────────────
-- ALTER TABLE payments REPLICA IDENTITY FULL;
