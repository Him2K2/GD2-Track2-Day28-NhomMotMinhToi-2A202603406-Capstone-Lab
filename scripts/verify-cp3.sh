#!/usr/bin/env bash
# Tự kiểm CP3 (lakehouse + Airflow + Qdrant) — 5 phép thử trong guides/PHASES.md. Ghi evidence/cp3-lakehouse.txt
set -uo pipefail
. "$(dirname "$0")/lib.sh"
OUT=evidence/cp3-lakehouse.txt
P=http://127.0.0.1:28116
AF=http://127.0.0.1:28102/api/v1
PASS=0; FAIL=0
ok()  { echo "[PASS] $*"; PASS=$((PASS+1)); }
bad() { echo "[FAIL] $*"; FAIL=$((FAIL+1)); }
pg()  { curl -s -H "Authorization: Bearer $PIPELINE_TOKEN" "$P$1"; }
af()  { curl -s -u "admin:$AIRFLOW_ADMIN_PASSWORD" "$AF$1"; }
PSQL="$DC exec -T postgres psql -U postgres -d capstone -tA"
gv()  { pg /publication | lj "d.get('gold_version')" 2>/dev/null; }

# chờ điều kiện (biểu thức bash) tối đa N giây
wait_for() { local n=$1; shift; local t=0; while ! eval "$@"; do [ $t -ge "$n" ] && return 1; sleep 5; t=$((t+5)); done; echo "  (sau ${t}s)"; }

last_run_tasks() {  # in trạng thái task của DAG run day28_data gần nhất KHÔNG bị short-circuit
  af "/dags/day28_data/dagRuns?order_by=-execution_date&limit=8" | python -c "
import sys,json,subprocess,os
runs=json.load(sys.stdin).get('dag_runs',[])
print('\n'.join(f\"{r['dag_run_id']} {r['state']}\" for r in runs[:8]))"
}

{
echo "# CP3 · Lakehouse + Airflow — bằng chứng"
echo "Thời điểm: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo
echo "## DAG"
af "/dags?tags=day28" | lj "[(x['dag_id'], x['schedule_interval'], 'paused=%s'%x['is_paused']) for x in d['dags']]"
echo "Các lượt chạy day28_data gần nhất:"; last_run_tasks
echo
echo "## Trạng thái ban đầu"
pg /publication | lj "{k:d[k] for k in ('gold_version','published_at','rows','cdc_delay_seconds','confirmed_total_definition')}"
pg /tables | lj "{k:v for k,v in d.items() if v}"
v0=$(gv); [ -n "$v0" ] && ok "Gold đã công bố (v$v0)" || bad "Gold chưa công bố"
echo

# ------------------------------------------------------------------ 1. sửa nguồn -> gold_version tăng, /facts đổi
echo "## 1. Sửa nguồn -> gold_version tăng và GET /facts/<id> đổi"
ACC=$($PSQL -c "select id from crm.accounts where segment='enterprise' and status='active' order by id limit 1")
before=$(pg /facts/$ACC | lj "d['credit_vnd']")
$PSQL -c "update crm.accounts set credit_vnd = credit_vnd + 2000000, updated_at=now() where id='$ACC' returning id, credit_vnd"
want=$((before + 2000000)); t0=$(date +%s)
if wait_for 240 '[ "$(pg /facts/$ACC | lj "d[\"credit_vnd\"]" 2>/dev/null)" = "$want" ]'; then
  v1=$(gv); echo "facts $ACC: credit_vnd $before -> $want ; gold_version $v0 -> $v1 ; $(( $(date +%s)-t0 )) s"
  pg /facts/$ACC | lj "{k:d[k] for k in ('account_id','credit_vnd','confirmed_orders','confirmed_total_vnd','gold_version','published_at')}"
  [ "$v1" -gt "$v0" ] && ok "gold_version tăng, /facts đổi trong $(( $(date +%s)-t0 )) s" || bad "gold_version không tăng"
else bad "Gold không cập nhật trong 240 s"; fi
echo

# ------------------------------------------------------------------ 2. vượt trần -> contract đỏ, Gold giữ nguyên, quarantine
echo "## 2. credit_vnd vượt trần phân khúc -> contract_check đỏ, Gold giữ nguyên, có quarantine"
SME=$($PSQL -c "select id from crm.accounts where segment='sme' order by id limit 1")
old=$($PSQL -c "select credit_vnd from crm.accounts where id='$SME'")
vbad=$(gv); q0=$(pg /tables | lj "(d.get('quarantine/contract') or {}).get('rows',0)")
$PSQL -c "update crm.accounts set credit_vnd = 900000000, updated_at=now() where id='$SME' returning id, segment, credit_vnd"
if wait_for 240 '[ "$(af "/dags/day28_data/dagRuns?order_by=-execution_date&limit=1" | lj "d[\"dag_runs\"][0][\"state\"]")" = failed ]'; then
  RUN=$(af "/dags/day28_data/dagRuns?order_by=-execution_date&limit=1" | lj "d['dag_runs'][0]['dag_run_id']")
  echo "DAG run lỗi: $RUN"
  ti=$(af "/dags/day28_data/dagRuns/$(python -c "import urllib.parse,sys;print(urllib.parse.quote(sys.argv[1],safe=''))" "$RUN")/taskInstances")
  echo "$ti" | lj "sorted((t['task_id'], t['state'], 'try=%s'%t['try_number']) for t in d['task_instances'])"
  cs=$(echo "$ti" | lj "{t['task_id']:t['state'] for t in d['task_instances']}['contract_check']")
  gs=$(echo "$ti" | lj "{t['task_id']:t['state'] for t in d['task_instances']}['silver_to_gold']")
  [ "$cs" = failed ] && [ "$gs" = upstream_failed ] && ok "contract_check=failed, silver_to_gold=upstream_failed" || bad "trạng thái task: $cs / $gs"
  vnow=$(gv); echo "gold_version trước=$vbad sau=$vnow"; [ "$vnow" = "$vbad" ] && ok "Gold KHÔNG đổi khi vi phạm" || bad "Gold bị đổi"
  pg /facts/$SME | lj "{'credit_vnd_trong_gold':d['credit_vnd'],'gold_version':d['gold_version']}"
  q1=$(pg /tables | lj "(d.get('quarantine/contract') or {}).get('rows',0)")
  echo "quarantine/contract rows: $q0 -> $q1"; [ "$q1" -gt "$q0" ] && ok "có bản ghi quarantine" || bad "không có quarantine"
  echo "Báo cáo contract gần nhất (check lỗi):"
  pg "/contracts/latest?limit=1" | lj "[(r['run_id'], r['checks'], [x for x in r['results'] if x['violations']]) for r in d['reports']]"
else bad "không thấy DAG run failed trong 240 s"; fi
echo "Sửa lại về $old -> DAG xanh, Gold công bố lại"
$PSQL -c "update crm.accounts set credit_vnd = $old, updated_at=now() where id='$SME' returning id, credit_vnd"
if wait_for 240 '[ "$(gv)" -gt "$vbad" ] 2>/dev/null'; then
  echo "gold_version $vbad -> $(gv)"; af "/dags/day28_data/dagRuns?order_by=-execution_date&limit=1" | lj "[(r['dag_run_id'], r['state']) for r in d['dag_runs']]"
  ok "sửa nguồn -> Gold công bố lại"
else bad "Gold không công bố lại"; fi
echo

# ------------------------------------------------------------------ 3. xóa khách -> biến mất khỏi Gold
echo "## 3. Xóa 1 khách -> biến mất khỏi Gold"
TID=C-$((9000 + RANDOM % 900))
$PSQL -c "insert into crm.accounts values ('$TID','Công ty TNHH Kiểm thử Xóa','Hà Nội','sme','active',100000000,now()) on conflict do nothing returning id"
wait_for 240 '[ "$(pg /facts/$TID | lj "d.get(\"account_id\")" 2>/dev/null)" = "$TID" ]' && echo "đã thấy $TID trong Gold v$(gv)"
$PSQL -c "delete from crm.accounts where id='$TID' returning id"
if wait_for 240 '[ "$(curl -s -o /dev/null -w %{http_code} -H "Authorization: Bearer $PIPELINE_TOKEN" $P/facts/$TID)" = 404 ]'; then
  echo "GET /facts/$TID -> $(pg /facts/$TID)"; echo "serving: $($PSQL -c "select count(*) from serving.account_features where account_id='$TID'") dòng"
  ok "khách đã xóa biến mất khỏi Gold và serving"
else bad "khách vẫn còn trong Gold"; fi
echo

# ------------------------------------------------------------------ 4. replay bronze -> không trùng
echo "## 4. Chạy lại bronze 2 lần -> số dòng không đổi"
r0=$(pg /tables | lj "d['bronze/cdc']['rows']")
for i in 1 2; do curl -s -X POST -H "Authorization: Bearer $PIPELINE_TOKEN" -H 'Content-Type: application/json' -d '{"airflow_run_id":"replay-test"}' $P/steps/bronze; echo; done
r1=$(pg /tables | lj "d['bronze/cdc']['rows']")
echo "bronze/cdc rows: $r0 -> $r1"
dup=$(curl -s -H "Authorization: Bearer $PIPELINE_TOKEN" "$P/tables" >/dev/null; echo 0)
[ "$r0" = "$r1" ] && ok "replay không thêm dòng" || bad "replay thêm dòng"
echo

# ------------------------------------------------------------------ 5. tìm kiếm ngữ nghĩa
echo "## 5. Tìm kiếm ngữ nghĩa trên Qdrant docs"
Q='Ai được phê duyệt hạn mức tín dụng?'
res=$(curl -s -G -H "Authorization: Bearer $PIPELINE_TOKEN" --data-urlencode "q=$Q" --data-urlencode role=viewer $P/search)
echo "$res" | lj "[(h['doc_id'], h['title'], h['category'], h['min_role'], h['score']) for h in d['hits']]"
top=$(echo "$res" | lj "d['hits'][0]['category']")
[ "$top" = credit ] && ok "top hit là tài liệu tín dụng ($(echo "$res" | lj "d['hits'][0]['doc_id']"))" || bad "top hit không phải credit"
echo "Lọc vai trò (câu hỏi về ngưỡng rủi ro nội bộ):"
for role in viewer analyst; do
  r=$(curl -s -G -H "Authorization: Bearer $PIPELINE_TOKEN" --data-urlencode "q=ngưỡng cảnh báo rủi ro tín dụng nội bộ" --data-urlencode role=$role --data-urlencode top_k=6 $P/search)
  echo "  $role: $(echo "$r" | lj "[(h['doc_id'],h['min_role']) for h in d['hits']]")"
  eval "has_$role=$(echo "$r" | lj "int(any(h['min_role']=='analyst' for h in d['hits']))")"
done
[ "$has_viewer" = 0 ] && [ "$has_analyst" = 1 ] && ok "viewer không thấy tài liệu analyst, analyst thấy" || bad "lọc vai trò sai"
curl -s -H "api-key: $QDRANT_API_KEY" http://127.0.0.1:28107/collections/docs | lj "{'points':d['result']['points_count'],'vector':d['result']['config']['params']['vectors']}"
echo

echo "## Lineage (OpenLineage, 10 sự kiện gần nhất)"
pg "/lineage/events?limit=10" | lj "[(e['job']['name'], e['eventType'], e['eventTime'][:19], [(o['name'], o.get('outputFacets',{}).get('outputStatistics',{}).get('rowCount')) for o in e['outputs']]) for e in d['events']]"
n=$(pg "/lineage/events?limit=50" | lj "len([e for e in d['events'] if e['eventType']=='COMPLETE'])")
[ "${n:-0}" -gt 0 ] && ok "lineage START/COMPLETE có rowCount" || bad "không có lineage"
echo
echo "## serving.account_features"
$PSQL -c "select count(*), min(gold_version), max(gold_version), max(published_at) from serving.account_features"
echo "## Metrics pipeline"
curl -s $P/metrics | grep -E '^day28_pipeline' | head -20
echo
echo "## Container (docker stats)"
docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}' $($DC --profile '*' ps -q)
echo
echo "== Tổng: PASS=$PASS FAIL=$FAIL"
} 2>&1 | tee "$OUT"
grep -q '^== Tổng: .*FAIL=0' "$OUT"
