#!/usr/bin/env bash
# Tự kiểm CP4 (JWT, 3 MCP server, LiteLLM /mcp, A2A) -> evidence/cp4-gateway-mcp-a2a.txt
set -uo pipefail
. "$(dirname "$0")/lib.sh"
OUT=evidence/cp4-gateway-mcp-a2a.txt
{
echo "# CP4 · Gateway, MCP, A2A — bằng chứng"
echo "Thời điểm: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "Phiên bản thư viện (image svc-base):"
docker run --rm vin-day28/svc-base:1 sh -c "grep -iE '^(mcp|a2a-sdk|pyjwt)==' /app/pip-freeze.txt"
echo
$DC --profile tools run --rm --no-deps -T -v "$(pwd -W)/scripts:/checks:ro" -e A2A_TOKEN -e LITELLM_KEY_AGENT \
  mcp-data python /checks/cp4_checks.py
echo
echo "## Metrics MCP (từ chối theo vai trò)"
for p in 28112 28113 28114; do curl -s http://127.0.0.1:$p/metrics | grep -E '^day28_(mcp|credit)' ; done
curl -s http://127.0.0.1:28111/metrics | grep -E '^day28_a2a'
echo
echo "## Container (docker stats)"
docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}' $($DC --profile '*' ps -q)
} 2>&1 | tee "$OUT"
grep -q '^== Tổng: .*FAIL=0' "$OUT"
