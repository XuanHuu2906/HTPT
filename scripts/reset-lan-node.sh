#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

cd "$ROOT_DIR"

echo "[1/2] Stopping containers and removing PostgreSQL volume (docker/lan.yml down -v)..."
docker compose --env-file local.env -f docker/lan.yml down -v

echo "[2/2] Removing local Desktop Client ticket journal (~/.railway-client/journal)..."
rm -rf "$HOME/.railway-client/journal"

echo "[OK] Done! Khi cả 5 máy đều đã chạy xong lệnh này, chạy tiếp:"
echo "     docker compose --env-file local.env -f docker/lan.yml up -d --wait --wait-timeout 90"
