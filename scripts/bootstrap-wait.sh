#!/usr/bin/env bash
# Chờ lakehouse sẵn sàng sau khi dựng từ máy trống: Gold đã công bố và tài liệu đã nằm trong Qdrant.
# Kích DAG day28_docs ngay (không chờ lịch 10 phút).
set -uo pipefail
. "$(dirname "$0")/lib.sh"
AF=http://127.0.0.1:28102/api/v1
trigger() { curl -s -u "admin:$AIRFLOW_ADMIN_PASSWORD" -X POST -H 'Content-Type: application/json' -d '{}' "$AF/dags/day28_docs/dagRuns" >/dev/null || true; }
trigger
t=0
while :; do
  [ $t -gt 0 ] && [ $((t % 120)) = 0 ] && trigger   # kích lại DAG tài liệu nếu Qdrant vẫn trống
  gv=$(curl -s -H "Authorization: Bearer $PIPELINE_TOKEN" http://127.0.0.1:28116/publication | lj "d.get('gold_version')" 2>/dev/null)
  pts=$(curl -s -H "api-key: $QDRANT_API_KEY" http://127.0.0.1:28107/collections/docs | lj "d['result']['points_count']" 2>/dev/null)
  if [ -n "$gv" ] && [ "$gv" != None ] && [ "${pts:-0}" -gt 0 ] 2>/dev/null; then echo "  bootstrap xong: Gold v$gv, Qdrant docs=$pts (${t}s)"; exit 0; fi
  [ $t -ge 600 ] && { echo "  bootstrap QUÁ HẠN (gold=$gv docs=$pts)" >&2; exit 1; }
  sleep 10; t=$((t+10))
done
