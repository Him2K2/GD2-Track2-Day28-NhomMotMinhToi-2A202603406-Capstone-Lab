#!/usr/bin/env bash
# make up STAGE=cp1 : khởi động idempotent các service của một chặng, chờ sẵn sàng.
set -euo pipefail
STAGE=${1:-cp1}
bash "$(dirname "$0")/init-env.sh"
. "$(dirname "$0")/lib.sh"

[ -s models/paraphrase-multilingual-MiniLM-L12-v2/model.safetensors ] || bash scripts/models.sh

P=$(profiles_for "$STAGE")
echo "== up $STAGE ($P)"
$DC $P up -d
for s in postgres minio qdrant; do wait_healthy $s 180; done
case "$STAGE" in
  cp1|core)
    wait_healthy embedding 300
    wait_healthy litellm 400
    bash scripts/litellm-keys.sh
    ;;
esac
$DC $P ps --format 'table {{.Service}}\t{{.Status}}'
