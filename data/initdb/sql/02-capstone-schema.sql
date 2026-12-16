-- Schema khoi tao cho DB capstone (idempotent)
CREATE EXTENSION IF NOT EXISTS vector;

CREATE SCHEMA IF NOT EXISTS crm;
CREATE SCHEMA IF NOT EXISTS erp;
CREATE SCHEMA IF NOT EXISTS serving;

CREATE TABLE IF NOT EXISTS crm.accounts (
    id text PRIMARY KEY,
    display_name text NOT NULL,
    region text NOT NULL,
    segment text NOT NULL CHECK (segment IN ('sme', 'mid', 'enterprise')),
    status text NOT NULL CHECK (status IN ('active', 'paused', 'pending')),
    credit_vnd bigint NOT NULL CHECK (credit_vnd >= 0),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS erp.orders (
    id text PRIMARY KEY,
    account_id text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    amount_vnd bigint NOT NULL CHECK (amount_vnd >= 0),
    status text NOT NULL CHECK (status IN ('draft', 'confirmed', 'paid')),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS erp.credit_requests (
    id text PRIMARY KEY,
    account_id text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    requested_vnd bigint NOT NULL CHECK (requested_vnd > 0),
    reason text NOT NULL,
    status text NOT NULL CHECK (status IN ('submitted', 'approved', 'rejected')),
    idempotency_key text NOT NULL UNIQUE,
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS serving.account_features (
    account_id text PRIMARY KEY,
    display_name text NOT NULL,
    region text NOT NULL,
    segment text NOT NULL,
    status text NOT NULL,
    credit_vnd bigint NOT NULL,
    confirmed_order_count integer NOT NULL,
    confirmed_total_vnd bigint NOT NULL,
    open_credit_requests integer NOT NULL,
    gold_version bigint NOT NULL,
    published_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_orders_account_id ON erp.orders(account_id);
CREATE INDEX IF NOT EXISTS idx_credit_requests_account_id ON erp.credit_requests(account_id);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'day28_publication') THEN
        CREATE PUBLICATION day28_publication FOR TABLE crm.accounts, erp.orders, erp.credit_requests;
    END IF;
END
$$;

-- Quyen toi thieu cho cdc (doc + replication)
GRANT USAGE ON SCHEMA crm, erp TO cdc;
GRANT SELECT ON crm.accounts, erp.orders, erp.credit_requests TO cdc;

-- Quyen toi thieu cho ingest (ghi bang serving.*)
GRANT USAGE ON SCHEMA serving TO ingest;
GRANT SELECT, INSERT, UPDATE, DELETE ON serving.account_features TO ingest;

-- Quyen toi thieu cho agent_app (doc CRM/ERP/serving, chi INSERT erp.credit_requests)
GRANT USAGE ON SCHEMA crm, erp, serving TO agent_app;
GRANT SELECT ON crm.accounts, erp.orders, erp.credit_requests, serving.account_features TO agent_app;
GRANT INSERT ON erp.credit_requests TO agent_app;
