# Hàm dùng chung cho scripts/*.sh (source, không chạy trực tiếp)
cd "$(dirname "${BASH_SOURCE[0]}")/.."
set -a; . ./.env; [ -f .work/litellm-keys.env ] && . ./.work/litellm-keys.env; set +a
DC="docker compose"
export MSYS_NO_PATHCONV=1   # Git Bash trên Windows: không tự đổi /models -> C:/Program Files/Git/models

# Profile theo chặng (máy RAM thấp: chỉ bật phần cần)
profiles_for() {
  case "$1" in
    cp1|core) echo "--profile llm" ;;
    cp2|cdc)  echo "--profile cdc" ;;
    cp3|lake) echo "--profile cdc --profile lake --profile llm" ;;
    cp4|tools) echo "--profile serve --profile llm --profile tools" ;;
    cp5|agent) echo "--profile serve --profile llm --profile tools --profile agent" ;;
    cp6|obs) echo "--profile serve --profile llm --profile tools --profile agent --profile obs" ;;
    cp6full|full|all) echo "--profile cdc --profile lake --profile llm --profile tools --profile agent --profile obs" ;;
    lite) echo "--profile serve --profile llm --profile tools --profile agent --profile obs" ;;
    *) echo "unknown stage: $1" >&2; return 1 ;;
  esac
}

# Chờ một service healthy (compose --wait treo khi có service chạy 1 lần)
wait_healthy() {
  local svc=$1 timeout=${2:-300} t=0 cid st
  while :; do
    cid=$($DC ps -q "$svc" 2>/dev/null)
    st=$([ -n "$cid" ] && docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$cid" 2>/dev/null)
    [ "$st" = healthy ] && { echo "  $svc: healthy"; return 0; }
    [ $t -ge $timeout ] && { echo "  $svc: QUÁ HẠN ($st)" >&2; $DC logs --tail 30 "$svc" >&2; return 1; }
    sleep 3; t=$((t+3))
  done
}

lj() { python -c "import sys,json;d=json.load(sys.stdin);print(eval(sys.argv[1]))" "$1"; }   # đọc JSON từ stdin
