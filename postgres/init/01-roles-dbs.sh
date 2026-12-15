#!/bin/bash
# Chạy MỘT lần khi volume rỗng. Tạo vai trò tối thiểu quyền và các database.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username postgres --dbname capstone <<SQL
CREATE ROLE cdc         LOGIN REPLICATION PASSWORD '${CDC_PASSWORD}';
CREATE ROLE ingest      LOGIN PASSWORD '${INGEST_DB_PASSWORD}';
CREATE ROLE agent_app   LOGIN PASSWORD '${APP_DB_PASSWORD}';
CREATE ROLE airflow     LOGIN PASSWORD '${AIRFLOW_DB_PASSWORD}';
CREATE ROLE litellm     LOGIN PASSWORD '${LITELLM_DB_PASSWORD}';
CREATE ROLE langfuse    LOGIN PASSWORD '${LANGFUSE_DB_PASSWORD}';
CREATE ROLE agent_state LOGIN PASSWORD '${AGENT_DB_PASSWORD}';

CREATE DATABASE airflow  OWNER airflow;
CREATE DATABASE litellm  OWNER litellm;
CREATE DATABASE langfuse OWNER langfuse;
CREATE DATABASE agent    OWNER agent_state;
REVOKE ALL ON DATABASE capstone FROM PUBLIC;
GRANT CONNECT ON DATABASE capstone TO cdc, ingest, agent_app;
SQL
