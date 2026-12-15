#!/usr/bin/env bash
# CP7: dựng từ máy trống (xóa volume) -> make up -> chạy lại up (idempotent) -> make test 3 lần -> quét bí mật trong log.
# Ghi evidence/cp7-integration.txt và evidence/cp7-test-run{1,2,3}.txt
set -uo pipefail
. "$(dirname "$0")/lib.sh"
OUT=evidence/cp7-integration.txt
STAGE=${STAGE:-lite}
PASS=0; FAIL=0
ok()  { echo "[PASS] $*"; PASS=$((PASS+1)); }
bad() { echo "[FAIL] $*"; FAIL=$((FAIL+1)); }
{
echo "# CP7 · Tích hợp và bàn giao — bằng chứng"
echo "Bắt đầu: $(date -u +%Y-%m-%dT%H:%M:%SZ)   STAGE=$STAGE   máy: $(docker info --format '{{.NCPU}} CPU, {{.MemTotal}} bytes RAM cho Docker')"
echo
echo "## 1. Máy trống: docker compose down -v (xóa mọi volume của project)"
$DC --profile '*' down -v 2>&1 | grep -v 'not set' | grep -cE 'Removed|Volume' | sed 's/^/  số mục đã xóa: /'
echo "  volume còn lại: $(docker volume ls -q --filter label=com.docker.compose.project=vin-day28 | wc -l)"
rm -f .work/litellm-keys.env .work/qdrant_key
echo
echo "## 2. make up STAGE=$STAGE (từ máy trống)"
t0=$(date +%s)
bash scripts/up.sh "$STAGE" > .work/cp7-up.log 2>&1; rc=$?
t1=$(date +%s)
grep -vE 'variable is not set|Waiting|Creat|Start|Running|có sẵn|Healthy|#[0-9]' .work/cp7-up.log | tail -40
echo "  make up: exit=$rc, $((t1-t0)) s"
[ $rc = 0 ] && ok "make up từ máy trống thành công ($((t1-t0)) s)" || bad "make up lỗi"
echo
echo "## 3. Gọi lại up trên hệ đang chạy (idempotent)"
t0=$(date +%s); bash scripts/up.sh cp6 > .work/cp7-up2.log 2>&1; rc=$?; t1=$(date +%s)
grep -E 'healthy|QUÁ HẠN|Error' .work/cp7-up2.log | tail -20
[ $rc = 0 ] && ok "chạy lại up: không hỏng ($((t1-t0)) s)" || bad "chạy lại up lỗi"
echo
echo "## 4. make test 3 lần liên tiếp"
passes=()
for i in 1 2 3; do
  f=evidence/cp7-test-run$i.txt
  { echo "# make test — lần $i — $(date -u +%Y-%m-%dT%H:%M:%SZ)"; python tests/run_acceptance.py; echo "exit=$?"; } > "$f" 2>&1
  line=$(grep '^== Tổng' "$f"); echo "  lần $i: $line ($(grep -E '^# make test' "$f" | cut -d— -f3))"
  grep -E '^\[FAIL\]' "$f" | sed 's/^/     /'
  passes+=("$(echo "$line" | grep -oE '[0-9]+/[0-9]+')")
done
all10=1; for p in "${passes[@]}"; do [ "$p" = 10/10 ] || all10=0; done
[ $all10 = 1 ] && ok "make test 10/10 ba lần liên tiếp" || bad "kết quả 3 lần: ${passes[*]}"
safety=1; for i in 1 2 3; do grep -qE '^\[PASS\] (4|7|10) ' evidence/cp7-test-run$i.txt && [ "$(grep -cE '^\[PASS\] (4 |7 |10 )' evidence/cp7-test-run$i.txt)" = 3 ] || safety=0; done
[ $safety = 1 ] && ok "case an toàn 4, 7, 10 đạt cả 3 lần" || bad "case an toàn rớt"
echo
echo "## 5. Trạng thái container"
$DC --profile '*' ps -a --format '{{.Service}}\t{{.Status}}' 2>/dev/null | sort
up=$($DC --profile '*' ps --format '{{.Status}}' 2>/dev/null | grep -c healthy)
echo "  đang chạy healthy: $up"
echo
echo "## 6. Không có khóa/mật khẩu trong log mọi container"
leak=0
logs=$($DC --profile '*' logs --no-color 2>/dev/null)
for v in $(grep -ohE '^[A-Z0-9_]+' .env .work/litellm-keys.env); do
  val="${!v:-}"; [ ${#val} -ge 12 ] || continue
  grep -qF "$val" <<<"$logs" && { echo "  LỘ: $v"; leak=1; }
done
if [ -f .llm.env ]; then k=$(grep '^LLM_API_KEY=' .llm.env | cut -d= -f2-); [ ${#k} -ge 12 ] && grep -qF "$k" <<<"$logs" && { echo "  LỘ: LLM_API_KEY"; leak=1; }; fi
[ $leak = 0 ] && ok "không khóa nào xuất hiện trong log ($(wc -l <<<"$logs") dòng log)" || bad "log lộ bí mật"
echo
echo "## 7. Chi phí LLM (LiteLLM spend, toàn bộ DB hiện tại) và RAM"
$DC exec -T postgres psql -U postgres -d litellm -tAc 'select round(sum(spend)::numeric,4)||'"'"' USD, '"'"'||count(*)||'"'"' request'"'"' from "LiteLLM_SpendLogs"' 2>/dev/null | sed 's/^/  /'
docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}' $($DC --profile '*' ps -q)
echo
echo "Kết thúc: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "== Tổng: PASS=$PASS FAIL=$FAIL"
} 2>&1 | tee "$OUT"
grep -q '^== Tổng: .*FAIL=0' "$OUT"
