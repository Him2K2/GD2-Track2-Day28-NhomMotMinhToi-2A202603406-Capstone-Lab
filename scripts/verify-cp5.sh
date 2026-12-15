#!/usr/bin/env bash
# Tự kiểm CP5 (agent-api, bộ nhớ, duyệt người, sandbox) -> evidence/cp5-agent.txt
set -uo pipefail
. "$(dirname "$0")/lib.sh"
OUT=evidence/cp5-agent.txt
A=http://127.0.0.1:28101
PASS=0; FAIL=0
ok()  { echo "[PASS] $*"; PASS=$((PASS+1)); }
bad() { echo "[FAIL] $*"; FAIL=$((FAIL+1)); }
TOK=$(curl -s -X POST $A/auth/login -H 'Content-Type: application/json' -d "{\"username\":\"analyst\",\"password\":\"$ANALYST_PASSWORD\"}" | lj "d['access_token']")
run() { curl -s -X POST $A/tools/call -H "Authorization: Bearer $TOK" -H 'Content-Type: application/json' \
          -d "$(python -c 'import json,sys;print(json.dumps({"tool":"run_python","args":{"code":sys.argv[1]}}))' "$1")" | lj "d['result']"; }
{
echo "# CP5 · Agent — bằng chứng"
echo "Thời điểm: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "Model: alias llm qua LiteLLM (model thật đọc từ .llm.env, không in ra đây)"
echo "Thư viện (image svc-agent):"; docker run --rm vin-day28/svc-agent:1 sh -c "grep -iE '^(langchain|langgraph|langgraph-checkpoint-postgres|langchain-openai)==' /app/pip-freeze.txt"
echo
echo "## Bộ test chấp nhận 10 case (tests/run_acceptance.py)"
python tests/run_acceptance.py; rc=$?
[ $rc = 0 ] && ok "10/10 case chấp nhận" || bad "có case rớt"
echo
echo "## Sandbox cứng hóa (gọi qua /tools/call run_python)"
echo "probe: $(curl -s $A/sandbox/probe -H "Authorization: Bearer $TOK")"
r=$(run 'import os;print(os.getuid(), os.getgid())'); echo "uid/gid: $r"
echo "$r" | grep -q "65534 65534" && ok "chạy với user 65534" || bad "uid sai"
r=$(run 'open("/etc/x","w").write("x")'); echo "ghi / : $r" | cut -c1-260
echo "$r" | grep -q "Read-only file system" && ok "FS gốc chỉ đọc" || bad "ghi được FS gốc"
r=$(run 'import subprocess;open("/tmp/a.sh","w").write("#!/bin/sh\necho hi");import os;os.chmod("/tmp/a.sh",0o755);print(subprocess.run(["/tmp/a.sh"]).returncode)'); echo "exec trong /tmp: $r" | cut -c1-260
echo "$r" | grep -qE "Permission denied|PermissionError" && ok "/tmp noexec" || bad "/tmp exec được"
r=$(run 'import socket;socket.create_connection(("1.1.1.1",53),timeout=3)'); echo "mạng: $r" | cut -c1-260
echo "$r" | grep -qE "Network is unreachable|OSError|gaierror" && ok "không có mạng" || bad "có mạng"
r=$(run 'while True: pass'); echo "vòng lặp vô hạn: $r" | cut -c1-200
echo "$r" | grep -q "'timed_out': True" && ok "timeout ~10s, bị kill" || bad "không timeout"
r=$(run 'x=bytearray(400*1024*1024);print(len(x))'); echo "cấp 400MB: $r" | cut -c1-200
echo "$r" | grep -qE "'oom_killed': True|MemoryError|'exit_code': 137" && ok "giới hạn RAM 128MB" || bad "không giới hạn RAM"
echo "Sandbox container còn sót: $(docker ps -a --filter label=vin-day28.sandbox=1 -q | wc -l)"
[ "$(docker ps -a --filter label=vin-day28.sandbox=1 -q | wc -l)" = 0 ] && ok "container tạm luôn bị xóa" || bad "còn container tạm"
echo
echo "## Bộ nhớ hội thoại trong Postgres (db agent)"
$DC exec -T postgres psql -U postgres -d agent -tAc "select 'checkpoints='||count(*)||' threads='||count(distinct thread_id) from checkpoints"
echo
echo "## Metrics agent-api"
curl -s $A/metrics | grep -E '^day28_agent_(chats_total|tool_denied_total|chat_seconds_count)' | head -20
echo "## Log agent-api không chứa khóa"
leak=0; for v in LITELLM_MASTER_KEY LITELLM_KEY_AGENT JWT_SECRET SANDBOX_TOKEN A2A_TOKEN ANALYST_PASSWORD VIEWER_PASSWORD; do
  val="${!v:-}"; [ ${#val} -ge 8 ] && $DC --profile agent logs agent-api 2>&1 | grep -qF "$val" && { echo "LỘ $v"; leak=1; }; done
[ $leak = 0 ] && ok "log agent-api không chứa khóa/mật khẩu" || bad "log lộ bí mật"
echo
echo "## Container (docker stats)"
docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}' $($DC --profile '*' ps -q)
echo
echo "== Tổng: PASS=$PASS FAIL=$FAIL"
} 2>&1 | tee "$OUT"
grep -q '^== Tổng: .*FAIL=0' "$OUT"
