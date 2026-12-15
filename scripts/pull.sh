#!/usr/bin/env bash
# Kéo image của một chặng, thử lại khi mạng chập chờn. Bỏ qua image đã có.
set -uo pipefail
. "$(dirname "$0")/lib.sh"
STAGE=${1:-cp1}
P=$(profiles_for "$STAGE")
for img in $($DC $P config --images | grep -v "^vin-day28/" | sort -u) ${EXTRA_IMAGES:-}; do
  docker image inspect "$img" >/dev/null 2>&1 && { echo "có sẵn  $img"; continue; }
  for try in 1 2 3 4 5 6; do
    echo "kéo     $img (lần $try)"
    docker pull -q "$img" >/dev/null 2>&1 && { echo "xong    $img"; break; }
    sleep $((try * 10))
  done
  docker image inspect "$img" >/dev/null 2>&1 || { echo "THẤT BẠI $img" >&2; exit 1; }
done
