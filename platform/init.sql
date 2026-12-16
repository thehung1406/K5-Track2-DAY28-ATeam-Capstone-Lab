\set ON_ERROR_STOP on
SET log_statement = 'none';
\getenv pw CDC_PASSWORD
CREATE ROLE cdc LOGIN REPLICATION PASSWORD :'pw';
\getenv pw INGEST_DB_PASSWORD
CREATE ROLE ingest LOGIN PASSWORD :'pw';
\getenv pw APP_DB_PASSWORD
CREATE ROLE agent_app LOGIN PASSWORD :'pw';
\getenv pw AIRFLOW_DB_PASSWORD
CREATE ROLE airflow LOGIN PASSWORD :'pw';
\getenv pw LITELLM_DB_PASSWORD
CREATE ROLE litellm LOGIN PASSWORD :'pw';
\getenv pw LANGFUSE_DB_PASSWORD
CREATE ROLE langfuse LOGIN PASSWORD :'pw';
\getenv pw AGENT_DB_PASSWORD
CREATE ROLE agent_state LOGIN PASSWORD :'pw';
REVOKE CONNECT, TEMPORARY ON DATABASE capstone FROM PUBLIC;
GRANT CONNECT ON DATABASE capstone TO cdc, ingest, agent_app;
CREATE DATABASE airflow OWNER airflow;
REVOKE CONNECT, TEMPORARY ON DATABASE airflow FROM PUBLIC;
CREATE DATABASE litellm OWNER litellm;
REVOKE CONNECT, TEMPORARY ON DATABASE litellm FROM PUBLIC;
CREATE DATABASE langfuse OWNER langfuse;
REVOKE CONNECT, TEMPORARY ON DATABASE langfuse FROM PUBLIC;
CREATE DATABASE agent OWNER agent_state;
REVOKE CONNECT, TEMPORARY ON DATABASE agent FROM PUBLIC;
CREATE EXTENSION vector;
CREATE SCHEMA crm;
CREATE SCHEMA erp;
CREATE SCHEMA serving AUTHORIZATION ingest;
GRANT USAGE ON SCHEMA crm, erp TO cdc, agent_app;
GRANT USAGE ON SCHEMA serving TO agent_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA crm, erp GRANT SELECT ON TABLES TO cdc, agent_app;
ALTER DEFAULT PRIVILEGES FOR ROLE ingest IN SCHEMA serving GRANT SELECT ON TABLES TO agent_app;
CREATE TABLE crm.accounts (
  id text PRIMARY KEY, display_name text NOT NULL, region text NOT NULL,
  segment text NOT NULL CHECK (segment IN ('sme','mid','enterprise')),
  status text NOT NULL CHECK (status IN ('active','paused','pending')),
  credit_vnd bigint NOT NULL CHECK (credit_vnd >= 0), updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE erp.orders (
  id text PRIMARY KEY, account_id text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
  amount_vnd bigint NOT NULL CHECK (amount_vnd >= 0),
  status text NOT NULL CHECK (status IN ('draft','confirmed','paid')),
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE erp.credit_requests (
  id text PRIMARY KEY, account_id text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE, requested_vnd bigint NOT NULL CHECK (requested_vnd > 0),
  reason text NOT NULL, status text NOT NULL CHECK (status IN ('submitted','approved','rejected')),
  idempotency_key text NOT NULL UNIQUE, updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE serving.account_features (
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
ALTER TABLE serving.account_features OWNER TO ingest;
CREATE INDEX idx_orders_account_id ON erp.orders(account_id);
CREATE INDEX idx_credit_requests_account_id ON erp.credit_requests(account_id);
GRANT SELECT ON crm.accounts, erp.orders, erp.credit_requests TO cdc, agent_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON serving.account_features TO ingest;
GRANT SELECT ON serving.account_features TO agent_app;
GRANT INSERT ON erp.credit_requests TO agent_app;
CREATE PUBLICATION day28_publication FOR TABLE crm.accounts, erp.orders, erp.credit_requests;
