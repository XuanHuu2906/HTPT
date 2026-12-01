#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

echo "=== [1/4] Khoi dong cum 10 container Docker (5 Backend Nodes + 5 PostgreSQL 16) ==="
docker compose -f docker/compose.dev.yml --profile nodes up -d

echo "=== [2/4] Mo cua so JavaFX Cluster Monitor ==="
nohup mvn -q -pl desktop-monitor javafx:run >/tmp/railway-monitor.log 2>&1 &

echo "=== [3/4] Mo cua so JavaFX Desktop Client ==="
nohup mvn -q -pl desktop-client javafx:run >/tmp/railway-client.log 2>&1 &

echo "=== [4/4] Mo cua so Live 5-Node Logs (loc sach heartbeat) ==="
if command -v ghostty >/dev/null 2>&1; then
  nohup ghostty --title="Railway 5-Node Live Logs (Nhom 6)" -e "$REPO_ROOT/scripts/watch-demo-logs.sh" >/tmp/railway-demo-logs.log 2>&1 &
else
  "$REPO_ROOT/scripts/watch-demo-logs.sh"
fi

echo "Hoan tat! Monitor + Client + Live 5-Node Logs da duoc mo."
