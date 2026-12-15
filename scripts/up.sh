#!/usr/bin/env bash
# make up [STAGE=...] : khởi động idempotent, chờ sẵn sàng. Gọi lại trên hệ đang chạy không làm hỏng gì.
#   lite (mặc định, máy RAM ~8 GB): bootstrap dữ liệu + CDC + lakehouse (cp3), rồi tắt kafka/connect/airflow
#        và bật agent + quan sát (cp6). Gold/Qdrant đã công bố vẫn được phục vụ.
#   full (máy >= 16 GB): toàn bộ 22 container cùng lúc.
#   cp1..cp6: từng chặng.
set -euo pipefail
STAGE=${1:-lite}
bash "$(dirname "$0")/init-env.sh"
. "$(dirname "$0")/lib.sh"

if [ "$STAGE" = lite ]; then
  bash scripts/up.sh cp3
  bash scripts/bootstrap-wait.sh
  echo "== lite: tắt kafka/connect/airflow để giải phóng RAM (Gold & Qdrant đã công bố)"
  $DC --profile cdc --profile lake stop kafka connect airflow 2>&1 | grep -v 'not set' || true
  exec bash scripts/up.sh cp6
fi
if [ "$STAGE" = full ]; then
  bash scripts/up.sh cp3
  bash scripts/bootstrap-wait.sh
  exec bash scripts/up.sh cp6full
fi

[ -s models/paraphrase-multilingual-MiniLM-L12-v2/model.safetensors ] || bash scripts/models.sh

P=$(profiles_for "$STAGE")
echo "== up $STAGE ($P)"
bash scripts/pull.sh "$STAGE" || exit 1
case "$STAGE" in cp3|lake|cp4*|cp5*|cp6*) $DC $P build -q ;; esac
case "$STAGE" in cp6*|obs) mkdir -p .work; printf %s "$QDRANT_API_KEY" > .work/qdrant_key ;; esac   # Prometheus scrape Qdrant
$DC $P up -d
for s in postgres minio qdrant; do wait_healthy $s 180; done
case "$STAGE" in
  cp1|core)
    wait_healthy embedding 300
    wait_healthy litellm 400
    bash scripts/litellm-keys.sh
    ;;
  cp3|lake)
    bash scripts/seed.sh
    wait_healthy kafka 240; wait_healthy connect 300
    $DC $P up register-cdc --exit-code-from register-cdc 2>&1 | grep -E 'connector|Error' || true
    wait_healthy embedding 300; wait_healthy litellm 400; bash scripts/litellm-keys.sh
    set -a; . ./.work/litellm-keys.env; set +a; $DC $P up -d pipeline   # nạp key pipeline
    wait_healthy pipeline 240; wait_healthy airflow 400
    ;;
  cp4|tools|cp5|agent|cp6|cp6full|obs)
    wait_healthy embedding 300; wait_healthy litellm 400; bash scripts/litellm-keys.sh
    set -a; . ./.work/litellm-keys.env; set +a; $DC $P up -d   # nạp key cho pipeline/mcp/research
    for s in pipeline mcp-data mcp-knowledge mcp-actions research-agent; do wait_healthy $s 240; done
    case "$STAGE" in cp5|agent|cp6|cp6full|obs) wait_healthy sandbox-runner 180; wait_healthy agent-api 300 ;; esac
    case "$STAGE" in cp6|cp6full|obs) for s in clickhouse redis langfuse-web grafana; do wait_healthy $s 420; done ;; esac
    ;;
  cp2|cdc)
    bash scripts/seed.sh
    wait_healthy kafka 240
    wait_healthy connect 300
    $DC $P up register-cdc --exit-code-from register-cdc 2>&1 | grep -E 'connector|Error|exited' || true
    ;;
esac
$DC $P ps --format 'table {{.Service}}\t{{.Status}}'
