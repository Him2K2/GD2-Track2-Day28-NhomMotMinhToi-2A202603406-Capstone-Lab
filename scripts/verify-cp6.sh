#!/usr/bin/env bash
# Tự kiểm CP6 (Prometheus, SLO, Grafana, Langfuse) -> evidence/cp6-observability.txt
set -uo pipefail
. "$(dirname "$0")/lib.sh"
OUT=evidence/cp6-observability.txt
PR=http://127.0.0.1:28106
GF=http://127.0.0.1:28105
LF=http://127.0.0.1:28109
P=http://127.0.0.1:28116
PASS=0; FAIL=0
ok()  { echo "[PASS] $*"; PASS=$((PASS+1)); }
bad() { echo "[FAIL] $*"; FAIL=$((FAIL+1)); }
alert_state() { curl -s "$PR/api/v1/rules?type=alert" | python -c "
import sys,json
for g in json.load(sys.stdin)['data']['groups']:
  for r in g['rules']:
    if r['name']==sys.argv[1]: print(r['state']); break" "$1"; }
wait_alert() { local name=$1 want=$2 n=${3:-240} t=0; while [ "$(alert_state "$name")" != "$want" ]; do [ $t -ge $n ] && return 1; sleep 10; t=$((t+10)); done; echo "  $name -> $want sau ${t}s"; }
heartbeat() { curl -s -X POST -H "Authorization: Bearer $PIPELINE_TOKEN" -H 'Content-Type: application/json' -d '{"airflow_run_id":"cp6-heartbeat"}' $P/steps/docs_bronze >/dev/null; }

{
echo "# CP6 · Quan sát — bằng chứng"
echo "Thời điểm: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo
echo "## Tạo lưu lượng thật (bộ chấp nhận 10 case) để metrics/trace có dữ liệu"
heartbeat
python tests/run_acceptance.py 2>&1 | grep -E '^\[|^== '
heartbeat
sleep 30
echo
echo "## Prometheus targets"
t=$(curl -s "$PR/api/v1/targets")
echo "$t" | lj "sorted((x['labels']['job'], x['health']) for x in d['data']['activeTargets'])"
up=$(echo "$t" | lj "sum(x['health']=='up' for x in d['data']['activeTargets'])"); tot=$(echo "$t" | lj "len(d['data']['activeTargets'])")
echo "up=$up / $tot"; [ "$up" = 10 ] && [ "$tot" = 10 ] && ok "Prometheus 10/10 target up" || bad "target up $up/$tot"
echo
echo "## Rule SLO đã nạp"
curl -s "$PR/api/v1/rules" | lj "[(g['name'], [(r['name'], r.get('state', r['type'])) for r in g['rules']]) for g in d['data']['groups']]"
n=$(curl -s "$PR/api/v1/rules" | lj "sum(len(g['rules']) for g in d['data']['groups'])"); [ "${n:-0}" -ge 9 ] && ok "$n rule (recording + alert) nạp" || bad "rule chưa nạp"
echo "Giá trị SLO hiện tại:"
for q in 'day28:agent_availability:ratio_1h' 'day28:agent_latency_p95:5m' 'day28:agent_chats:rate1h' 'time() - max(day28_pipeline_bronze_heartbeat_seconds)'; do
  echo "  $q = $(curl -s -G "$PR/api/v1/query" --data-urlencode "query=$q" | lj "[round(float(r['value'][1]),3) for r in d['data']['result']]")"; done
firing=$(curl -s "$PR/api/v1/alerts" | lj "[a['labels']['alertname'] for a in d['data']['alerts'] if a['state']=='firing']")
echo "Alert đang firing khi hệ chạy bình thường/nhàn rỗi: $firing"
[ "$firing" = "[]" ] && ok "không báo sai khi nhàn rỗi (Gold không đổi nhưng PipelineStalled không firing)" || bad "alert sai: $firing"
echo
echo "## Alert: tắt pipeline -> ScrapeDown / PipelineStalled firing; bật lại -> hết"
$DC $(profiles_for cp6) stop pipeline 2>&1 | grep -v 'not set' | tail -1
wait_alert ScrapeDown firing 240 && wait_alert PipelineStalled firing 240 && ok "tắt pipeline -> ScrapeDown & PipelineStalled firing" || bad "alert không firing"
curl -s "$PR/api/v1/alerts" | lj "[(a['labels']['alertname'], a['labels'].get('job'), a['state'], a['activeAt'][:19]) for a in d['data']['alerts']]"
$DC $(profiles_for cp6) start pipeline 2>&1 | grep -v 'not set' | tail -1; wait_healthy pipeline 120; heartbeat
wait_alert ScrapeDown inactive 240 && wait_alert PipelineStalled inactive 240 && ok "bật lại -> alert hết" || bad "alert không tắt"
echo
echo "## Grafana dashboard"
dash=$(curl -s "$GF/api/dashboards/uid/day28")
echo "$dash" | lj "{'title':d['dashboard']['title'],'panels':len(d['dashboard']['panels'])}"
echo "$dash" | python -c "import sys,json;[print(p['title'].replace(chr(10),' ')+'\t'+p['targets'][0]['expr']) for p in json.load(sys.stdin)['dashboard']['panels']]" > .work/panels.tsv
withdata=0
while IFS=$'\t' read -r title expr; do
  n=$(curl -s -G "$PR/api/v1/query" --data-urlencode "query=$expr" | lj "len(d['data']['result'])" 2>/dev/null)
  echo "  [$([ "${n:-0}" -gt 0 ] && echo có || echo trống)] $title (series=$n)"
  [ "${n:-0}" -gt 0 ] && withdata=$((withdata+1))
done < .work/panels.tsv
[ $withdata -ge 12 ] && ok "$withdata panel có dữ liệu (>= 12)" || bad "chỉ $withdata panel có dữ liệu"
echo
echo "## Langfuse trace"
AUTH="$LANGFUSE_PUBLIC_KEY:$LANGFUSE_SECRET_KEY"
sleep 20
tr=$(curl -s -m 120 -u "$AUTH" "$LF/api/public/traces?limit=30&name=agent-chat")
lt=$(curl -s -m 120 -u "$AUTH" "$LF/api/public/traces?limit=30&name=litellm-acompletion")
ac=$(echo "$tr" | lj "[x for x in d['data'] if x['name']=='agent-chat']")
echo "agent-chat traces: $(echo "$tr" | lj "len([x for x in d['data'] if x['name']=='agent-chat'])"); ví dụ sessionId: $(echo "$tr" | lj "[x['sessionId'] for x in d['data'] if x['name']=='agent-chat'][:3]")"
TOOLS="read_crm read_erp query_gold get_lineage search_documents get_document create_credit_request run_python ask_research_agent"
ntool=0
for tid in $(echo "$tr" | lj "' '.join(x['id'] for x in d['data'][:8])"); do
  obs=$(curl -s -m 60 -u "$AUTH" "$LF/api/public/observations?traceId=$tid&limit=100")
  ntool=$(echo "$obs" | python -c "import sys,json;T=set(sys.argv[1].split());print(len([o for o in json.load(sys.stdin)['data'] if o['type'] in ('TOOL','SPAN') and o['name'] in T]))" "$TOOLS")
  if [ "${ntool:-0}" -gt 0 ]; then
    echo "trace $tid (session $(echo "$tr" | lj "[x['sessionId'] for x in d['data'] if x['id']=='$tid'][0]")):"
    echo "$obs" | lj "sorted({(o['type'], o['name']) for o in d['data']})"; break
  fi
done
[ "${ntool:-0}" -gt 0 ] && ok "trace agent-chat có span tool, sessionId=<user>:<thread>" || bad "không có span tool"
nl=$(echo "$lt" | lj "len(d['data'])")
[ "${nl:-0}" -gt 0 ] && ok "có trace riêng của LiteLLM ($nl)" || bad "không có trace LiteLLM"
echo
echo "## Container (docker stats)"
docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}' $($DC --profile '*' ps -q)
echo
echo "== Tổng: PASS=$PASS FAIL=$FAIL"
} 2>&1 | tee "$OUT"
grep -q '^== Tổng: .*FAIL=0' "$OUT"
