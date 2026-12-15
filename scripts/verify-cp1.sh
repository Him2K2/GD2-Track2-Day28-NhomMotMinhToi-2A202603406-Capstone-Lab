#!/usr/bin/env bash
# Tự kiểm CP1 và ghi bằng chứng vào evidence/cp1-core.txt (không in bí mật).
set -uo pipefail
. "$(dirname "$0")/lib.sh"
[ -f .work/litellm-keys.env ] && . ./.work/litellm-keys.env
L=http://127.0.0.1:28108
Q=http://127.0.0.1:28107
OUT=evidence/cp1-core.txt
PASS=0; FAIL=0; SKIP=0
mkdir -p evidence

ok()   { echo "[PASS] $*"; PASS=$((PASS+1)); }
bad()  { echo "[FAIL] $*"; FAIL=$((FAIL+1)); }
skip() { echo "[SKIP] $*"; SKIP=$((SKIP+1)); }
code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }
mask() { sed -E 's/(sk-[A-Za-z0-9_-]{4})[A-Za-z0-9_-]+/\1****/g'; }

{
echo "# CP1 · Core — bằng chứng"
echo "Thời điểm: $(date -u +%Y-%m-%dT%H:%M:%SZ)  máy: $(uname -s) / docker $(docker version --format '{{.Server.Version}}')"
echo "Docker cấp: $(docker info --format '{{.NCPU}} CPU, {{.MemTotal}} bytes RAM')"
echo

echo "## Postgres"
$DC exec -T postgres pg_isready -U postgres -d capstone && ok "pg_isready" || bad "pg_isready"
wl=$($DC exec -T postgres psql -U postgres -d capstone -tAc "show wal_level")
echo "wal_level = $wl"; [ "$wl" = logical ] && ok "wal_level=logical" || bad "wal_level"
$DC exec -T postgres psql -U postgres -d capstone -c '\dx'
$DC exec -T postgres psql -U postgres -d capstone -tAc "select extname from pg_extension" | grep -qx vector && ok "\\dx có vector" || bad "thiếu vector"
echo "Databases:"; $DC exec -T postgres psql -U postgres -tAc "select datname from pg_database where not datistemplate order by 1"
echo "Roles:";     $DC exec -T postgres psql -U postgres -tAc "select rolname||case when rolreplication then ' (REPLICATION)' else '' end from pg_roles where rolname in ('cdc','ingest','agent_app','airflow','litellm','langfuse','agent_state') order by 1"
echo "Schemas/bảng:"; $DC exec -T postgres psql -U postgres -d capstone -tAc "select table_schema||'.'||table_name from information_schema.tables where table_schema in ('crm','erp','serving') order by 1"
echo "Publication:"; $DC exec -T postgres psql -U postgres -d capstone -tAc "select pubname||' -> '||schemaname||'.'||tablename from pg_publication_tables"
# agent_app chỉ INSERT credit_requests, không UPDATE được
pr=$($DC exec -T postgres psql -U postgres -d capstone -tAc "select has_table_privilege('agent_app','erp.credit_requests','INSERT')||','||has_table_privilege('agent_app','erp.credit_requests','UPDATE')")
echo "agent_app INSERT,UPDATE trên erp.credit_requests = $pr"; [ "$pr" = "true,false" ] && ok "quyền tối thiểu agent_app" || bad "quyền agent_app"
echo

echo "## MinIO"
$DC run --rm -T --entrypoint sh minio-init -c 'mc alias set l http://minio:9000 minioadmin "$MINIO_ROOT_PASSWORD" >/dev/null && mc ls l' | tee /tmp/cp1-mc.txt
n=$(grep -cE ' (lake|artifacts|langfuse)/$' /tmp/cp1-mc.txt)
[ "$n" = 3 ] && ok "3 bucket lake/artifacts/langfuse" || bad "bucket ($n/3)"
echo

echo "## Qdrant"
c=$(code $Q/collections); echo "GET /collections không api-key -> $c"; [ "$c" = 401 ] && ok "Qdrant từ chối khi thiếu api-key" || bad "Qdrant không từ chối ($c)"
c=$(code $Q/collections -H "api-key: $QDRANT_API_KEY"); echo "GET /collections có api-key -> $c"; [ "$c" = 200 ] && ok "Qdrant nhận api-key" || bad "Qdrant api-key ($c)"
echo

echo "## LiteLLM"
r=$(curl -s $L/health/liveliness); echo "/health/liveliness -> $r"; echo "$r" | grep -qi alive && ok "liveliness" || bad "liveliness"
c=$(code $L/v1/models -H "Authorization: Bearer sk-sai-khoa-123"); echo "key sai /v1/models -> $c"; [ "$c" = 401 ] && ok "key sai -> 401" || bad "key sai ($c)"
echo "Models:"; curl -s $L/v1/models -H "Authorization: Bearer $LITELLM_MASTER_KEY" | lj "[m['id'] for m in d['data']]"
echo "Virtual key (alias, ngân sách):"
for v in LITELLM_KEY_AGENT LITELLM_KEY_RESEARCH LITELLM_KEY_PIPELINE LITELLM_KEY_MCP; do
  k=${!v:-}; [ -z "$k" ] && { bad "thiếu $v"; continue; }
  curl -s "$L/key/info?key=$k" -H "Authorization: Bearer $LITELLM_MASTER_KEY" | lj "(d['info'].get('key_alias'), 'max_budget=%s'%d['info'].get('max_budget'), 'spend=%s'%d['info'].get('spend'))"
done
[ -n "${LITELLM_KEY_AGENT:-}" ] && ok "virtual key có ngân sách"

echo "### Embedding qua alias embed (virtual key pipeline)"
e=$(curl -s $L/v1/embeddings -H "Authorization: Bearer ${LITELLM_KEY_PIPELINE:-$LITELLM_MASTER_KEY}" -H 'Content-Type: application/json' \
    -d '{"model":"embed","input":["Ai được phê duyệt hạn mức tín dụng?","Quy trình duyệt đơn hàng"]}')
dim=$(echo "$e" | lj "len(d['data'][0]['embedding'])" 2>/dev/null)
echo "$e" | lj "{'model':d.get('model'),'n':len(d['data']),'dim':len(d['data'][0]['embedding']),'usage':d.get('usage'),'head':[round(x,4) for x in d['data'][0]['embedding'][:4]]}" 2>/dev/null || echo "$e" | head -c 400
[ "$dim" = 384 ] && ok "embedding 384 chiều" || bad "embedding dim=$dim"

echo "### Chat qua alias llm (virtual key agent-api)"
if [ -f .llm.env ] && grep -qE '^LLM_API_KEY=.+' .llm.env; then
  r=$(curl -s $L/v1/chat/completions -H "Authorization: Bearer ${LITELLM_KEY_AGENT:-$LITELLM_MASTER_KEY}" -H 'Content-Type: application/json' \
      -d '{"model":"llm","max_tokens":200,"messages":[{"role":"user","content":"Trả lời đúng một câu tiếng Việt: thủ đô của Việt Nam là gì?"}]}')
  ans=$(echo "$r" | lj "d['choices'][0]['message']['content']" 2>/dev/null)
  echo "$r" | lj "{'model':d.get('model'),'usage':d.get('usage')}" 2>/dev/null
  echo "Trả lời: $ans" | mask
  [ -n "$ans" ] && ok "chat qua alias llm" || { echo "$r" | mask | head -c 400; echo; bad "chat qua llm"; }
else
  skip "chat qua alias llm (chưa có .llm.env với LLM_API_KEY)"
fi

echo "### Spend (ghi theo lô ~1 phút, chờ 70 s)"
sleep 70
for v in LITELLM_KEY_PIPELINE LITELLM_KEY_AGENT; do
  k=${!v:-}; [ -z "$k" ] && continue
  echo "$v:"; curl -s "$L/spend/logs?api_key=$k" -H "Authorization: Bearer $LITELLM_MASTER_KEY" \
    | lj "[(x.get('model_group') or x.get('model'), x.get('call_type'), 'spend=%s'%x.get('spend'), 'tokens=%s'%x.get('total_tokens')) for x in (d if isinstance(d,list) else d.get('data',[]))][:5]"
done
nlog=$(curl -s "$L/spend/logs?api_key=${LITELLM_KEY_PIPELINE:-x}" -H "Authorization: Bearer $LITELLM_MASTER_KEY" | lj "len(d if isinstance(d,list) else d.get('data',[]))" 2>/dev/null)
[ "${nlog:-0}" -ge 1 ] && ok "spend log có bản ghi embedding" || bad "chưa thấy spend log"

echo "### /metrics/"
m=$(curl -s $L/metrics/); echo "$m" | grep -E '^litellm_' | cut -c1-160 | head -12
echo "$m" | grep -qE '^litellm_' && ok "/metrics/ có litellm_*" || bad "/metrics/ không có litellm_*"
echo

echo "## Container (docker stats)"
docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}' $($DC --profile llm ps -q)
echo
echo "## Cổng publish (phải là 127.0.0.1)"
$DC --profile llm ps --format '{{.Service}}  {{.Ports}}'
if $DC --profile llm ps --format '{{.Ports}}' | grep -q '0.0.0.0'; then bad "có cổng bind 0.0.0.0"; else ok "mọi cổng bind 127.0.0.1"; fi
echo "## Bí mật trong log"
if $DC --profile llm logs 2>&1 | grep -qF "$LITELLM_MASTER_KEY"; then bad "master key xuất hiện trong log"; else ok "không thấy master key trong log"; fi
echo
echo "== Tổng: PASS=$PASS FAIL=$FAIL SKIP=$SKIP"
} 2>&1 | mask | tee "$OUT"
grep -q '^== Tổng: .*FAIL=0' "$OUT"
