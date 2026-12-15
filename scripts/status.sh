#!/usr/bin/env bash
set -euo pipefail
. "$(dirname "$0")/lib.sh"
$DC --profile '*' ps -a --format 'table {{.Service}}\t{{.Status}}\t{{.Ports}}'
docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}' $($DC --profile '*' ps -q) 2>/dev/null || true
