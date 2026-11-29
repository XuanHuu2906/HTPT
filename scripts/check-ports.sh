#!/usr/bin/env bash
# ==============================================================================
# TV3-D29: Pre-Demo Port, Docker Binding & 6-Machine LAN Probe Script
# Spec references: docs/specs/08-DEPLOYMENT.md (§3, §3.1, §6), configs/lan/PORTS.md
#
# Usage (3-Step 6-Machine Check without editing code):
#   Step 1 (each laptop 1..5): ./scripts/check-ports.sh --mode local --env-file <local.env>
#   Step 2 (mesh / laptop 6) : ./scripts/check-ports.sh --mode mesh  --env-file <local.env>
#   Step 3 (offline/dev test): ./scripts/check-ports.sh --mode self-test
# ==============================================================================

set -u

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

MODE="local"
ENV_FILE=""
PEERS_ARG=""
CLIENT_PORT=9100
PEER_PORT=9200
TIMEOUT_SEC=2
STRICT=0

WARNINGS=0
FAILURES=0

usage() {
  cat <<'EOF'
Usage: scripts/check-ports.sh [OPTIONS]

Options:
  --mode <local|mesh|dev|self-test>   Check mode (default: local)
  --env-file <path>                   Load NODE_ID, LAN_IP, NODE_PEERS from .env file
  --peers <node-1@ip1:9200,...>       Explicit 5-voter NODE_PEERS list (overrides env)
  --client-port <port>                Client TCP port (default: 9100)
  --peer-port <port>                  Raft Peer TCP port (default: 9200)
  --timeout-sec <sec>                 TCP connect timeout in seconds (default: 2)
  --strict                            Exit non-zero on warnings as well as failures
  -h, --help                          Show this help message
EOF
}

log_info()  { printf '%s [INFO] %s\n'  "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
log_ok()    { printf '%s [PASS] %s\n'  "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
log_warn()  { WARNINGS=$((WARNINGS + 1)); printf '%s [WARN] %s\n'  "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
log_fail()  { FAILURES=$((FAILURES + 1)); printf '%s [FAIL] %s\n'  "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >&2; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode)        MODE="${2:-}"; shift 2 ;;
    --env-file)    ENV_FILE="${2:-}"; shift 2 ;;
    --peers)       PEERS_ARG="${2:-}"; shift 2 ;;
    --client-port) CLIENT_PORT="${2:-9100}"; shift 2 ;;
    --peer-port)   PEER_PORT="${2:-9200}"; shift 2 ;;
    --timeout-sec) TIMEOUT_SEC="${2:-2}"; shift 2 ;;
    --strict)      STRICT=1; shift ;;
    -h|--help)     usage; exit 0 ;;
    *)             echo "Unknown argument: $1" >&2; usage; exit 2 ;;
  esac
done

case "${MODE}" in
  local|mesh|dev|self-test) ;;
  *) echo "Invalid --mode: ${MODE}" >&2; usage; exit 2 ;;
esac

# Load .env file safely (without executing arbitrary commands)
load_env_file() {
  local file="$1"
  if [[ ! -f "${file}" ]]; then
    log_fail "Env file not found: ${file}"
    return 1
  fi
  while IFS= read -r line || [[ -n "${line}" ]]; do
    line="${line%$'\r'}"
    [[ -z "${line}" || "${line}" =~ ^[[:space:]]*# ]] && continue
    if [[ "${line}" =~ ^([A-Za-z_][A-Za-z0-9_]*)=(.*)$ ]]; then
      local key="${BASH_REMATCH[1]}"
      local val="${BASH_REMATCH[2]}"
      val="${val#\"}"
      val="${val%\"}"
      val="${val#\'}"
      val="${val%\'}"
      export "${key}=${val}"
    fi
  done < "${file}"
}

if [[ -n "${ENV_FILE}" ]]; then
  load_env_file "${ENV_FILE}"
fi

EFFECTIVE_PEERS="${PEERS_ARG:-${NODE_PEERS:-}}"

is_placeholder_ip() {
  local ip="$1"
  case "${ip}" in
    192.168.10.11|192.168.10.12|192.168.10.13|192.168.10.14|192.168.10.15) return 0 ;;
    192.168.1.101|192.168.1.102|192.168.1.103|192.168.1.104|192.168.1.105) return 0 ;;
    ""|0.0.0.0|CHANGE_ME*) return 0 ;;
    *) return 1 ;;
  esac
}

probe_tcp() {
  local host="$1"
  local port="$2"
  local timeout_s="${3:-${TIMEOUT_SEC}}"

  if command -v nc >/dev/null 2>&1; then
    nc -z -w "${timeout_s}" "${host}" "${port}" >/dev/null 2>&1
    return $?
  fi

  if command -v timeout >/dev/null 2>&1; then
    timeout "${timeout_s}" bash -c "exec 3<>/dev/tcp/${host}/${port}" >/dev/null 2>&1
    local rc=$?
    exec 3>&- 2>/dev/null || true
    return "${rc}"
  fi

  bash -c "exec 3<>/dev/tcp/${host}/${port}" >/dev/null 2>&1
}

validate_peers_csv() {
  local csv="$1"
  if [[ -z "${csv}" ]]; then
    log_fail "NODE_PEERS is empty (expected 5 voters: node-1@IP:9200,...,node-5@IP:9200)"
    return 1
  fi

  local IFS=','
  read -ra entries <<< "${csv}"
  if [[ "${#entries[@]}" -ne 5 ]]; then
    log_fail "NODE_PEERS must contain exactly 5 voters, found ${#entries[@]}: ${csv}"
    return 1
  fi

  local placeholder_count=0
  local expected_id
  for expected_id in node-1 node-2 node-3 node-4 node-5; do
    local matched=0
    local entry
    for entry in "${entries[@]}"; do
      if [[ "${entry}" =~ ^(${expected_id})@([^:]+):([0-9]+)$ ]]; then
        matched=$((matched + 1))
        local host="${BASH_REMATCH[2]}"
        local port="${BASH_REMATCH[3]}"
        if [[ "${port}" != "${PEER_PORT}" ]]; then
          log_warn "Voter ${expected_id} uses peer port ${port} instead of standard ${PEER_PORT}"
        fi
        if is_placeholder_ip "${host}"; then
          placeholder_count=$((placeholder_count + 1))
        fi
      fi
    done
    if [[ "${matched}" -ne 1 ]]; then
      log_fail "NODE_PEERS missing or duplicated voter '${expected_id}' in: ${csv}"
      return 1
    fi
  done

  if [[ "${placeholder_count}" -gt 0 ]]; then
    log_warn "PLACEHOLDER_DETECTED: ${placeholder_count} voter(s) still use template/placeholder IPs; physical 6-laptop LAN is NOT verified."
  else
    log_ok "NODE_PEERS validated: 5 unique voters (node-1..node-5) with non-placeholder hosts"
  fi
  return 0
}

check_local_listener() {
  local port="$1"
  local label="$2"
  local bind_target="${LAN_IP:-127.0.0.1}"

  if command -v ss >/dev/null 2>&1; then
    if ss -tuln 2>/dev/null | grep -E "[:.]${port}[[:space:]]" >/dev/null 2>&1; then
      log_ok "Local listener active on TCP/${port} (${label})"
      return 0
    fi
  elif command -v netstat >/dev/null 2>&1; then
    if netstat -an 2>/dev/null | grep -E "[:.]${port}[[:space:]]" >/dev/null 2>&1; then
      log_ok "Local listener active on TCP/${port} (${label})"
      return 0
    fi
  fi

  if probe_tcp "${bind_target}" "${port}" "${TIMEOUT_SEC}" || probe_tcp "127.0.0.1" "${port}" "${TIMEOUT_SEC}"; then
    log_ok "Local TCP/${port} (${label}) accepts connections"
    return 0
  fi

  log_fail "No local listener detected on TCP/${port} (${label})"
  return 1
}

check_docker_lan_binding() {
  local lan_yml="${REPO_ROOT}/docker/lan.yml"
  if [[ ! -f "${lan_yml}" ]]; then
    log_warn "docker/lan.yml not found at ${lan_yml}"
    return 0
  fi

  if grep -q 'NODE_CLIENT_BIND: 0.0.0.0:9100' "${lan_yml}" \
     && grep -q 'NODE_PEER_BIND: 0.0.0.0:9200' "${lan_yml}" \
     && grep -q ':9100:9100/tcp' "${lan_yml}" \
     && grep -q ':9200:9200/tcp' "${lan_yml}"; then
    log_ok "docker/lan.yml port bindings verified (0.0.0.0:9100/9200 -> LAN_IP:9100/9200)"
  else
    log_fail "docker/lan.yml missing expected 9100/9200 TCP bindings"
  fi

  if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
    if [[ -n "${ENV_FILE}" ]]; then
      if docker compose --env-file "${ENV_FILE}" -f "${lan_yml}" config --quiet >/dev/null 2>&1; then
        log_ok "docker compose -f docker/lan.yml config --quiet passed for ${ENV_FILE}"
      else
        log_warn "docker compose config check failed for ${ENV_FILE} (verify NODE_ID, LAN_IP, NODE_PEERS, DB_NAME, DB_PASSWORD, BACKEND_IMAGE)"
      fi
    fi
  else
    log_info "Docker daemon not active in current shell; skipped live container ps check"
  fi
}

run_local_mode() {
  log_info "=== STEP 1: LOCAL NODE BINDING & DOCKER CHECK (${NODE_ID:-unknown}) ==="
  if [[ -n "${LAN_IP:-}" ]]; then
    if is_placeholder_ip "${LAN_IP}"; then
      log_warn "PLACEHOLDER_DETECTED: LAN_IP=${LAN_IP} is a template placeholder"
    else
      log_info "Measured LAN_IP=${LAN_IP}"
    fi
  else
    log_info "LAN_IP not set; probing loopback 127.0.0.1 for local listeners"
  fi

  check_docker_lan_binding
  check_local_listener "${CLIENT_PORT}" "Client/Monitor"
  check_local_listener "${PEER_PORT}" "Raft Peer"

  if [[ -n "${EFFECTIVE_PEERS}" ]]; then
    validate_peers_csv "${EFFECTIVE_PEERS}"
  fi
}

run_mesh_mode() {
  log_info "=== STEP 2: 6-MACHINE LAN MESH PROBE (5 VOTERS + LAPTOP 6 CLIENT/MONITOR) ==="
  if [[ -z "${EFFECTIVE_PEERS}" && -f "${REPO_ROOT}/configs/lan/node-1.properties" ]]; then
    EFFECTIVE_PEERS="$(grep -E '^node\.peers=' "${REPO_ROOT}/configs/lan/node-1.properties" | head -n1 | cut -d= -f2-)"
    log_info "Loaded fallback NODE_PEERS from configs/lan/node-1.properties"
  fi

  validate_peers_csv "${EFFECTIVE_PEERS}" || return 1

  local IFS=','
  read -ra entries <<< "${EFFECTIVE_PEERS}"
  local entry
  local reachable_client=0
  local reachable_peer=0
  local has_placeholder=0

  for entry in "${entries[@]}"; do
    if [[ "${entry}" =~ ^(node-[1-5])@([^:]+):([0-9]+)$ ]]; then
      local nid="${BASH_REMATCH[1]}"
      local host="${BASH_REMATCH[2]}"
      local pport="${BASH_REMATCH[3]}"
      if is_placeholder_ip "${host}"; then
        has_placeholder=1
        log_warn "Skipping real network claim for placeholder ${nid}@${host}"
      fi
      if probe_tcp "${host}" "${CLIENT_PORT}" "${TIMEOUT_SEC}"; then
        log_ok "${nid} Client/Monitor endpoint reachable: ${host}:${CLIENT_PORT}"
        reachable_client=$((reachable_client + 1))
      else
        log_fail "${nid} Client/Monitor endpoint UNREACHABLE: ${host}:${CLIENT_PORT}"
      fi
      if probe_tcp "${host}" "${pport}" "${TIMEOUT_SEC}"; then
        log_ok "${nid} Raft Peer endpoint reachable: ${host}:${pport}"
        reachable_peer=$((reachable_peer + 1))
      else
        log_fail "${nid} Raft Peer endpoint UNREACHABLE: ${host}:${pport}"
      fi
    fi
  done

  log_info "Laptop 6 (Client/Monitor, non-voter): Client-reachable=${reachable_client}/5, Peer-reachable=${reachable_peer}/5"
  if [[ "${has_placeholder}" -eq 1 ]]; then
    log_warn "6-machine LAN status: NOT_VERIFIED (placeholder IPs present)"
  elif [[ "${reachable_client}" -eq 5 && "${reachable_peer}" -eq 5 ]]; then
    log_ok "6-machine LAN mesh TCP probe: 5/5 Client (9100) + 5/5 Peer (9200) reachable"
  fi
}

run_dev_mode() {
  log_info "=== DEV PORT CHECK (127.0.0.1:9101..9105 & 9201..9205) ==="
  local idx
  for idx in 1 2 3 4 5; do
    local cport=$((9100 + idx))
    local pport=$((9200 + idx))
    if probe_tcp "127.0.0.1" "${cport}" "${TIMEOUT_SEC}"; then
      log_ok "node-${idx} DEV Client port reachable: 127.0.0.1:${cport}"
    else
      log_fail "node-${idx} DEV Client port UNREACHABLE: 127.0.0.1:${cport}"
    fi
    if probe_tcp "127.0.0.1" "${pport}" "${TIMEOUT_SEC}"; then
      log_ok "node-${idx} DEV Peer port reachable: 127.0.0.1:${pport}"
    else
      log_fail "node-${idx} DEV Peer port UNREACHABLE: 127.0.0.1:${pport}"
    fi
  done
}

run_self_test_mode() {
  log_info "=== STEP 3 (OFFLINE): SELF-TEST FOR scripts/check-ports.sh ==="

  # 1. Placeholder detection test
  if is_placeholder_ip "192.168.10.11" && ! is_placeholder_ip "10.20.30.41"; then
    log_ok "Self-test 1/4: Placeholder IP detector passed"
  else
    log_fail "Self-test 1/4: Placeholder IP detector failed"
  fi

  # 2. Valid 5-voter NODE_PEERS parser test (non-placeholder IPs)
  local prev_warnings="${WARNINGS}"
  validate_peers_csv "node-1@10.20.30.11:9200,node-2@10.20.30.12:9200,node-3@10.20.30.13:9200,node-4@10.20.30.14:9200,node-5@10.20.30.15:9200"
  if [[ "${WARNINGS}" -eq "${prev_warnings}" && "${FAILURES}" -eq 0 ]]; then
    log_ok "Self-test 2/4: Valid 5-voter NODE_PEERS parser passed"
  else
    log_fail "Self-test 2/4: Valid 5-voter NODE_PEERS parser failed"
  fi

  # 3. Docker lan.yml binding template check
  check_docker_lan_binding

  # 4. Ephemeral loopback TCP socket probe test (if python3 is available)
  if command -v python3 >/dev/null 2>&1; then
    local port_file
    port_file="$(mktemp)"
    python3 - "${port_file}" <<'PY' &
import socket, sys, time
s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s.bind(("127.0.0.1", 0))
s.listen(2)
with open(sys.argv[1], "w") as f:
    f.write(str(s.getsockname()[1]))
s.settimeout(4.0)
try:
    conn, _ = s.accept()
    conn.close()
except Exception:
    pass
finally:
    s.close()
PY
    local srv_pid=$!
    local waited=0
    local test_port=""
    while [[ "${waited}" -lt 20 ]]; do
      if [[ -s "${port_file}" ]]; then
        test_port="$(cat "${port_file}")"
        break
      fi
      sleep 0.05
      waited=$((waited + 1))
    done
    rm -f "${port_file}"

    if [[ -n "${test_port}" ]] && probe_tcp "127.0.0.1" "${test_port}" 2; then
      log_ok "Self-test 4/4: Loopback TCP probe succeeded on ephemeral port ${test_port}"
    else
      log_fail "Self-test 4/4: Loopback TCP probe failed on ephemeral port ${test_port:-unset}"
    fi
    wait "${srv_pid}" 2>/dev/null || true
  else
    log_info "python3 unavailable; skipped ephemeral socket listener in self-test"
  fi

  log_info "Self-test completed (note: physical 6-laptop LAN check requires --mode local / --mode mesh on real hosts)."
}

case "${MODE}" in
  local)     run_local_mode ;;
  mesh)      run_mesh_mode ;;
  dev)       run_dev_mode ;;
  self-test) run_self_test_mode ;;
esac

log_info "Summary: mode=${MODE}, warnings=${WARNINGS}, failures=${FAILURES}"
if [[ "${FAILURES}" -gt 0 ]]; then
  exit 1
fi
if [[ "${STRICT}" -eq 1 && "${WARNINGS}" -gt 0 ]]; then
  exit 1
fi
exit 0
