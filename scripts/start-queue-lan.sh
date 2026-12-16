#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

if [[ -z "${BOOKING_QUEUE_HOST:-}" || -z "${BOOKING_QUEUE_PASSWORD:-}" ]]; then
    echo "Usage: BOOKING_QUEUE_HOST=<LAN_IP_LAPTOP_6> BOOKING_QUEUE_PASSWORD=<PASSWORD> [BOOKING_QUEUE_PORT=5540] $0" >&2
    exit 1
fi

export BOOKING_QUEUE_PORT="${BOOKING_QUEUE_PORT:-5540}"
echo "=== Khoi dong Booking Queue FIFO tren Laptop 6 (${BOOKING_QUEUE_HOST}:${BOOKING_QUEUE_PORT}) ==="
docker compose -f docker/booking-queue.lan.yml up -d
echo "=== Da khoi dong. Tren 5 voter node (docker/lan.yml), truyen cung BOOKING_QUEUE_HOST, BOOKING_QUEUE_PORT, BOOKING_QUEUE_PASSWORD ==="
