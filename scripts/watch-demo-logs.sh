#!/usr/bin/env bash

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT" || exit 1

echo "================================================================================"
echo "  LIVE 5-NODE CLUSTER LOGS (LOC SACH HEARTBEAT — CHI HIEN SU KIEN QUAN TRONG)"
echo "  [RAFT-VOTE]   : Bau cu, bo phieu 1/5 -> 2/5 -> 3/5 MAJORITY, Step-down"
echo "  [RAFT]        : Thang cu LEADER / dung heartbeat"
echo "  [RAFT-COMMIT] : Dat da so 3/5 ACK -> commitIndex tang"
echo "  [DB-APPLY]    : Tung node ghi giao dich vao PostgreSQL doc lap"
echo "  [BOOKING]     : Ket qua BOOK / CANCEL / NO_QUORUM"
echo "  DbStateLoader : Phuc hoi du lieu ben vung tu DB khi khoi dong lai"
echo "================================================================================"

while true; do
  docker compose -f "$REPO_ROOT/docker/compose.dev.yml" --profile nodes logs -f --tail=60 \
    backend-node-1 backend-node-2 backend-node-3 backend-node-4 backend-node-5 2>&1 \
    | grep --line-buffered -E "\[(RAFT-VOTE|RAFT|RAFT-COMMIT|DB-APPLY|BOOKING|READY)\]|DbStateLoader successfully"
  sleep 1
done
