#!/usr/bin/env bash
set -euo pipefail
ENV_FILE="${1:-local.env}"
docker compose --env-file "$ENV_FILE" -f docker/lan.yml logs -f --tail=50 backend \
  | grep --line-buffered -E "RAFT-VOTE|RAFT-COMMIT|DB-APPLY|BOOKING|LEADER|ELECT"
