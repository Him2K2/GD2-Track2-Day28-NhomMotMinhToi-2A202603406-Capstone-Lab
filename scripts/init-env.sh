#!/usr/bin/env bash
# Tạo/điền .env theo danh sách tên trong .env.example: giữ giá trị đã có, biến thiếu/trống -> sinh ngẫu nhiên (hex 32).
# Chạy lại không đổi giá trị đã có. Khóa mô hình (LLM_*) nằm trong .llm.env, không ở .env.
set -euo pipefail
cd "$(dirname "$0")/.."
touch .env

get() { grep -E "^$1=" .env | tail -1 | cut -d= -f2- | tr -d '\r' || true; }

tmp=$(mktemp)
echo "# Sinh bởi scripts/init-env.sh — KHÔNG commit" > "$tmp"
for name in $(grep -oE '^[A-Z0-9_]+=' .env.example | tr -d '=' | grep -v '^LLM_'); do
  v=$(get "$name")
  [ -n "$v" ] || v=$(openssl rand -hex 16)
  echo "$name=$v" >> "$tmp"
done
mv "$tmp" .env
chmod 600 .env 2>/dev/null || true

if ! grep -qE '^LLM_API_KEY=.+' .llm.env 2>/dev/null; then
  echo "CẢNH BÁO: .llm.env chưa có LLM_API_KEY / LLM_MODEL -> alias 'llm' sẽ không chat được." >&2
fi
echo ".env sẵn sàng ($(grep -c '=' .env) biến)."
