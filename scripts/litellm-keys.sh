#!/usr/bin/env bash
# Tạo virtual key LiteLLM có ngân sách cho từng service (idempotent). Lưu vào .work/litellm-keys.env (gitignored).
set -euo pipefail
. "$(dirname "$0")/lib.sh"
URL=http://127.0.0.1:28108
OUT=.work/litellm-keys.env
mkdir -p .work; touch "$OUT"; chmod 600 "$OUT" 2>/dev/null || true

ensure_key() {  # $1 alias, $2 biến, $3 ngân sách USD
  local alias=$1 var=$2 budget=$3 cur
  cur=$(grep "^$var=" "$OUT" | cut -d= -f2- || true)
  if [ -n "$cur" ] && curl -fs "$URL/key/info?key=$cur" -H "Authorization: Bearer $LITELLM_MASTER_KEY" >/dev/null; then
    echo "  key $alias: đã có"; return
  fi
  local k
  k=$(curl -fs "$URL/key/generate" -H "Authorization: Bearer $LITELLM_MASTER_KEY" -H 'Content-Type: application/json' \
      -d "{\"key_alias\":\"$alias-$(date +%s)\",\"max_budget\":$budget,\"models\":[\"llm\",\"embed\"],\"metadata\":{\"service\":\"$alias\"}}" | lj "d['key']")
  grep -v "^$var=" "$OUT" > "$OUT.tmp" || true; echo "$var=$k" >> "$OUT.tmp"; mv "$OUT.tmp" "$OUT"
  echo "  key $alias: tạo mới (ngân sách $budget USD)"
}

ensure_key agent-api      LITELLM_KEY_AGENT    1.0
ensure_key research-agent LITELLM_KEY_RESEARCH 0.5
ensure_key pipeline       LITELLM_KEY_PIPELINE 0.1
ensure_key mcp-knowledge  LITELLM_KEY_MCP      0.1

# agent-api dùng MCP gateway /mcp: cấp quyền 3 MCP server cho key (idempotent, áp dụng cả key đã có)
. "$OUT"
curl -fs "$URL/key/update" -H "Authorization: Bearer $LITELLM_MASTER_KEY" -H 'Content-Type: application/json' \
  -d "{\"key\":\"$LITELLM_KEY_AGENT\",\"object_permission\":{\"mcp_servers\":[\"mcp_data\",\"mcp_knowledge\",\"mcp_actions\"]}}" >/dev/null \
  && echo "  key agent-api: cấp MCP mcp_data, mcp_knowledge, mcp_actions" || echo "  CẢNH BÁO: không cấp được MCP cho key agent-api" >&2
