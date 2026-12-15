-- Schema nguồn CRM/ERP + serving trong db capstone. Chạy MỘT lần khi volume rỗng.
CREATE EXTENSION IF NOT EXISTS vector;

CREATE SCHEMA crm;
CREATE SCHEMA erp;
CREATE SCHEMA serving;

CREATE TABLE crm.accounts (
  id           text PRIMARY KEY CHECK (id ~ '^C-[0-9]+$'),
  display_name text NOT NULL CHECK (length(trim(display_name)) > 0),
  region       text NOT NULL,
  segment      text NOT NULL CHECK (segment IN ('sme','mid','enterprise')),
  status       text NOT NULL CHECK (status IN ('active','paused','pending')),
  credit_vnd   bigint NOT NULL CHECK (credit_vnd >= 0),
  updated_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE erp.orders (
  id          text PRIMARY KEY CHECK (id ~ '^O-[0-9]+$'),
  account_id  text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
  amount_vnd  bigint NOT NULL CHECK (amount_vnd >= 0),
  status      text NOT NULL CHECK (status IN ('draft','confirmed','paid')),
  updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE erp.credit_requests (
  id              text PRIMARY KEY CHECK (id ~ '^R-[0-9]+$'),
  account_id      text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
  requested_vnd   bigint NOT NULL CHECK (requested_vnd > 0),
  reason          text NOT NULL,
  status          text NOT NULL CHECK (status IN ('submitted','approved','rejected')),
  idempotency_key text NOT NULL UNIQUE,
  updated_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE serving.account_features (
  account_id          text PRIMARY KEY,
  display_name        text,
  region              text,
  segment             text,
  credit_vnd          bigint,
  confirmed_orders    integer,
  confirmed_total_vnd bigint,
  open_requests       integer,
  gold_version        bigint NOT NULL,
  published_at        timestamptz NOT NULL
);

-- Quyền tối thiểu
GRANT USAGE ON SCHEMA crm, erp TO cdc, agent_app;
GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp TO cdc, agent_app;
GRANT INSERT ON erp.credit_requests TO agent_app;          -- chỉ INSERT, không UPDATE/DELETE
GRANT USAGE ON SCHEMA serving TO ingest, agent_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON serving.account_features TO ingest;
GRANT SELECT ON serving.account_features TO agent_app;

-- CDC: publication cố định (Debezium không tự tạo)
CREATE PUBLICATION day28_publication FOR TABLE crm.accounts, erp.orders, erp.credit_requests;
