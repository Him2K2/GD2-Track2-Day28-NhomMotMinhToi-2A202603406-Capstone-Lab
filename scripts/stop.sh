#!/usr/bin/env bash
# Dừng mọi container của project (giữ volume để chặng sau dùng tiếp).
set -euo pipefail
. "$(dirname "$0")/lib.sh"
$DC --profile '*' stop
$DC --profile '*' ps -a --format 'table {{.Service}}\t{{.Status}}'
