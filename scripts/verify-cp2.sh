#!/usr/bin/env bash
# Tự kiểm CP2 (dữ liệu + CDC) và ghi bằng chứng evidence/cp2-cdc.txt
set -uo pipefail
. "$(dirname "$0")/lib.sh"
OUT=evidence/cp2-cdc.txt
PASS=0; FAIL=0
ok()  { echo "[PASS] $*"; PASS=$((PASS+1)); }
bad() { echo "[FAIL] $*"; FAIL=$((FAIL+1)); }
PSQL="$DC exec -T postgres psql -U postgres -d capstone -tA"
KBIN=/opt/kafka/bin
kexec() { $DC --profile cdc exec -T kafka "$@"; }
SEED=${SEED:-28}
TMPD=.work/cp2; rm -rf "$TMPD"; mkdir -p "$TMPD"

{
echo "# CP2 · Dữ liệu và CDC — bằng chứng"
echo "Thời điểm: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo

echo "## Bộ sinh dữ liệu xác định (seed=$SEED, chạy 2 lần)"
a=$(python datagen/generate.py --seed $SEED --out "$TMPD/r1"); echo "lần 1: $a"
b=$(python datagen/generate.py --seed $SEED --out "$TMPD/r2"); echo "lần 2: $b"
c=$(python datagen/generate.py --seed $((SEED+1)) --out "$TMPD/r3"); echo "seed khác: $c"
h1=${a##*sha256=}; h2=${b##*sha256=}; h3=${c##*sha256=}
[ "$h1" = "$h2" ] && ok "cùng seed -> cùng checksum" || bad "checksum khác nhau"
[ "$h1" != "$h3" ] && ok "seed khác -> dữ liệu khác" || bad "seed không có tác dụng"
python - "$TMPD/r1" <<'EOF'
import csv, json, sys
d = sys.argv[1]; cap = {"sme": 4e8, "mid": 2e9, "enterprise": 1e10}
acc = list(csv.reader(open(f"{d}/seed/accounts.csv", encoding="utf-8")))
over = sum(int(r[5]) > cap[r[3]] for r in acc)
mult = all(int(r[5]) % 1_000_000 == 0 for r in acc)
docs = json.load(open(f"{d}/docs/docs.json", encoding="utf-8"))
print(f"khách={len(acc)} vùng={len({r[2] for r in acc})} vượt_trần={over} bội_1tr={mult} "
      f"tài_liệu={len(docs)} min_role_analyst={sum(x['min_role']=='analyst' for x in docs)} "
      f"có_DOC-VENDOR-07={'DOC-VENDOR-07' in {x['id'] for x in docs}}")
print("ví dụ:", acc[0][:6])
EOF
echo

echo "## Postgres (nguồn)"
cnt=$($PSQL -c "select (select count(*) from crm.accounts)||' '||(select count(*) from erp.orders)||' '||(select count(*) from erp.credit_requests)")
echo "crm.accounts erp.orders erp.credit_requests = $cnt"
read -r na no nr <<<"$cnt"
[ "$na" -ge 200 ] && [ "$no" -ge 2000 ] && [ "$nr" -ge 300 ] && ok "quy mô tối thiểu 200/2000/300" || bad "thiếu dòng"
$PSQL -c "select segment, count(*), max(credit_vnd) from crm.accounts group by 1 order by 1"
echo "Replication slot:"; $PSQL -c "select slot_name, plugin, active from pg_replication_slots"
echo

echo "## Debezium connector"
st=$(curl -s http://127.0.0.1:28115/connectors/vin-cdc/status)
echo "$st" | lj "{'connector':d['connector']['state'],'tasks':[t['state'] for t in d['tasks']]}"
echo "$st" | grep -q '"state":"RUNNING".*"state":"RUNNING"' && ok "connector vin-cdc RUNNING" || bad "connector không RUNNING"
echo

echo "## Topic Kafka"
topics=$(kexec $KBIN/kafka-topics.sh --bootstrap-server localhost:9092 --list | grep '^vin\.' | sort)
echo "$topics"
[ "$(echo "$topics" | grep -cE '^vin\.(crm\.accounts|erp\.orders|erp\.credit_requests)$')" = 3 ] && ok "đủ 3 topic vin.*" || bad "thiếu topic"
echo "Số bản ghi (end offset) mỗi topic sau snapshot:"
offs=$(kexec $KBIN/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic-partitions 'vin.crm.accounts:0,vin.erp.orders:0,vin.erp.credit_requests:0')
echo "$offs"
oa=$(echo "$offs" | grep '^vin.crm.accounts:' | cut -d: -f3)
oo=$(echo "$offs" | grep '^vin.erp.orders:' | cut -d: -f3)
or=$(echo "$offs" | grep '^vin.erp.credit_requests:' | cut -d: -f3)
[ "${oa:-0}" -ge "$na" ] && [ "${oo:-0}" -ge "$no" ] && [ "${or:-0}" -ge "$nr" ] && ok "snapshot đủ dòng" || bad "snapshot thiếu dòng"
echo "Mẫu 1 sự kiện snapshot (vin.crm.accounts, offset 0):"
kexec $KBIN/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic vin.crm.accounts --partition 0 --offset 0 \
  --max-messages 1 --timeout-ms 15000 --property print.key=true 2>/dev/null | cut -c1-600
echo

echo "## Sửa credit_vnd một khách -> sự kiện trong topic"
acc=$($PSQL -c "select id from crm.accounts where status='active' and segment='mid' order by id limit 1")
before=$($PSQL -c "select credit_vnd from crm.accounts where id='$acc'")
start=$(kexec $KBIN/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic-partitions vin.crm.accounts:0 | cut -d: -f3)
t0=$(date +%s)
$PSQL -c "update crm.accounts set credit_vnd = credit_vnd + 1000000, updated_at = now() where id='$acc' returning id, credit_vnd"
msg=$(kexec $KBIN/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic vin.crm.accounts --partition 0 --offset "$start" \
  --max-messages 1 --timeout-ms 30000 --property print.key=true 2>/dev/null)
t1=$(date +%s)
echo "khách $acc: credit_vnd $before -> $((before+1000000)); offset bắt đầu $start"
echo "$msg" | cut -c1-700
echo "$msg" | grep -q "\"op\":\"u\"" && echo "$msg" | grep -q "$((before+1000000))" \
  && ok "thấy sự kiện update trong $((t1-t0)) s" || bad "không thấy sự kiện"
echo

echo "## Container (docker stats)"
docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}' $($DC --profile cdc ps -q)
echo
echo "== Tổng: PASS=$PASS FAIL=$FAIL"
} 2>&1 | tee "$OUT"
grep -q '^== Tổng: .*FAIL=0' "$OUT"
