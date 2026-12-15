#!/usr/bin/env bash
# Sinh dữ liệu xác định (SEED, mặc định 28) và nạp vào Postgres nếu bảng nguồn còn rỗng (idempotent).
set -euo pipefail
. "$(dirname "$0")/lib.sh"
SEED=${SEED:-28}
python datagen/generate.py --seed "$SEED" --out data

PSQL="$DC exec -T postgres psql -v ON_ERROR_STOP=1 -U postgres -d capstone"
n=$($PSQL -tAc "select count(*) from crm.accounts")
if [ "$n" != 0 ]; then echo "Postgres đã có $n khách: bỏ qua nạp (idempotent)."; exit 0; fi

echo "Nạp dữ liệu seed=$SEED ..."
$PSQL -c "COPY crm.accounts(id,display_name,region,segment,status,credit_vnd,updated_at) FROM STDIN WITH (FORMAT csv)" < data/seed/accounts.csv
$PSQL -c "COPY erp.orders(id,account_id,amount_vnd,status,updated_at) FROM STDIN WITH (FORMAT csv)" < data/seed/orders.csv
$PSQL -c "COPY erp.credit_requests(id,account_id,requested_vnd,reason,status,idempotency_key,updated_at) FROM STDIN WITH (FORMAT csv)" < data/seed/credit_requests.csv
$PSQL -tAc "select 'accounts='||(select count(*) from crm.accounts)||' orders='||(select count(*) from erp.orders)||' credit_requests='||(select count(*) from erp.credit_requests)"
