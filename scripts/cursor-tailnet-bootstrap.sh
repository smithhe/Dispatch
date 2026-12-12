#!/usr/bin/env bash
# Generic Cursor-managed Cloud VM Tailnet & Dispatch MCP Bootstrap Script.
#
# Joins an approved Tailscale tailnet using an ephemeral scoped authkey (with automatic
# userspace-networking fallback when /dev/net/tun is unavailable), verifies HTTPS connectivity
# to Dispatch (/healthz and authenticated /api/v1/worker/me without logging credentials), and
# validates that the local static `dispatch-mcp` stdio binary responds cleanly to MCP `initialize`.
#
# Required environment variables:
#   TAILSCALE_AUTHKEY            (or TAILSCALE_AUTHKEY_FILE) Ephemeral scoped Tailscale authkey
#   DISPATCH_SERVER_URL          HTTPS URL of the Dispatch server reachable over the tailnet
#   DISPATCH_WORKER_TOKEN        (or DISPATCH_WORKER_TOKEN_FILE) Short-lived worker bearer token
#
# Optional environment variables:
#   DISPATCH_MCP_BIN             Path or name of the static dispatch-mcp binary (default: dispatch-mcp)
#   DISPATCH_TAILSCALE_HOSTNAME  Optional hostname registered on the tailnet
#   TAILSCALE_STATE_DIR          Persistent/ephemeral state directory for tailscaled
#   TAILSCALE_USERSPACE_NETWORKING  "auto" (default), "1" (force userspace), or "0" (require TUN)
#   TAILSCALE_SOCKS5_PORT        Local SOCKS5 port in userspace mode (default: 1055)
#   TAILSCALE_HTTP_PROXY_PORT    Local HTTP proxy port in userspace mode (default: 1056)
#   TAILSCALE_UP_TIMEOUT_SECS    Timeout waiting for tailscale up/status (default: 30)
#   DISPATCH_HTTP_TIMEOUT_SECS   Per-request curl timeout in seconds (default: 15)

set -euo pipefail
umask 077

# Guard against accidental shell trace leaking secrets.
set +x

log_info() {
  printf '[dispatch-bootstrap] %s\n' "$*" >&2
}

die() {
  printf '[dispatch-bootstrap] ERROR: %s\n' "$*" >&2
  exit 1
}

require_cmd() {
  local cmd="$1"
  command -v "$cmd" >/dev/null 2>&1 || die "required command not found in PATH: ${cmd}"
}

validate_positive_int() {
  local key="$1"
  local val="$2"
  [[ "$val" =~ ^[1-9][0-9]*$ ]] || die "${key} must be a positive integer"
}

validate_server_url() {
  local raw="$1"
  [[ -n "$raw" ]] || die "DISPATCH_SERVER_URL must not be empty"
  if [[ "$raw" =~ [[:space:]] ]] || [[ "$raw" == *"?"* ]] || [[ "$raw" == *"#"* ]] || [[ "$raw" == *"@"* ]]; then
    die "DISPATCH_SERVER_URL must not contain whitespace, credentials, query parameters, or fragments"
  fi
  if [[ "$raw" =~ ^https://[^/]+ ]]; then
    return 0
  fi
  if [[ "$raw" =~ ^http://(127\.0\.0\.1|localhost|\[::1\])(:[0-9]+)?(/.*)?$ ]]; then
    return 0
  fi
  die "DISPATCH_SERVER_URL must use https:// (http:// is permitted for loopback hosts only)"
}

trim_whitespace() {
  local value="$1"
  value="${value#"${value%%[![:space:]]*}"}"
  value="${value%"${value##*[![:space:]]}"}"
  printf '%s' "$value"
}

# ---------------------------------------------------------------------------
# 1. Validate required environment variables & tools (never echoing secrets)
# ---------------------------------------------------------------------------

require_cmd curl
require_cmd tailscale
require_cmd tailscaled

TMP_WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/dispatch-cursor-bootstrap.XXXXXX")"
AUTHKEY_TMP_FILE=""
CURL_CFG_TMP_FILE=""

cleanup_secrets() {
  if [[ -n "$AUTHKEY_TMP_FILE" && -f "$AUTHKEY_TMP_FILE" ]]; then
    rm -f "$AUTHKEY_TMP_FILE"
  fi
  if [[ -n "$CURL_CFG_TMP_FILE" && -f "$CURL_CFG_TMP_FILE" ]]; then
    rm -f "$CURL_CFG_TMP_FILE"
  fi
  if [[ -n "$TMP_WORK_DIR" && -d "$TMP_WORK_DIR" ]]; then
    rm -rf "$TMP_WORK_DIR"
  fi
}
trap cleanup_secrets EXIT INT TERM

# Resolve Tailscale authkey (env or file, never both).
HAS_TS_ENV=0
HAS_TS_FILE=0
[[ -n "${TAILSCALE_AUTHKEY:-}" ]] && HAS_TS_ENV=1
[[ -n "${TAILSCALE_AUTHKEY_FILE:-}" ]] && HAS_TS_FILE=1
if (( HAS_TS_ENV == 1 && HAS_TS_FILE == 1 )); then
  die "specify only one of TAILSCALE_AUTHKEY or TAILSCALE_AUTHKEY_FILE"
fi
if (( HAS_TS_ENV == 0 && HAS_TS_FILE == 0 )); then
  die "TAILSCALE_AUTHKEY (or TAILSCALE_AUTHKEY_FILE) is required"
fi

AUTHKEY_TMP_FILE="${TMP_WORK_DIR}/ts-authkey"
if (( HAS_TS_FILE == 1 )); then
  [[ -r "${TAILSCALE_AUTHKEY_FILE}" ]] || die "TAILSCALE_AUTHKEY_FILE is not readable"
  TS_KEY_VALUE="$(trim_whitespace "$(cat "${TAILSCALE_AUTHKEY_FILE}")")"
else
  TS_KEY_VALUE="$(trim_whitespace "${TAILSCALE_AUTHKEY}")"
fi
[[ -n "$TS_KEY_VALUE" ]] || die "Tailscale authkey must not be empty"
printf '%s\n' "$TS_KEY_VALUE" > "$AUTHKEY_TMP_FILE"
chmod 600 "$AUTHKEY_TMP_FILE"
unset TS_KEY_VALUE

# Resolve Dispatch server URL.
RAW_SERVER_URL="$(trim_whitespace "${DISPATCH_SERVER_URL:-}")"
validate_server_url "$RAW_SERVER_URL"
SERVER_URL="${RAW_SERVER_URL%/}"

# Resolve Dispatch worker bearer token (env or file, never both).
HAS_TOK_ENV=0
HAS_TOK_FILE=0
[[ -n "${DISPATCH_WORKER_TOKEN:-}" ]] && HAS_TOK_ENV=1
[[ -n "${DISPATCH_WORKER_TOKEN_FILE:-}" ]] && HAS_TOK_FILE=1
if (( HAS_TOK_ENV == 1 && HAS_TOK_FILE == 1 )); then
  die "specify only one of DISPATCH_WORKER_TOKEN or DISPATCH_WORKER_TOKEN_FILE"
fi
if (( HAS_TOK_ENV == 0 && HAS_TOK_FILE == 0 )); then
  die "DISPATCH_WORKER_TOKEN or DISPATCH_WORKER_TOKEN_FILE is required"
fi

if (( HAS_TOK_FILE == 1 )); then
  [[ -r "${DISPATCH_WORKER_TOKEN_FILE}" ]] || die "DISPATCH_WORKER_TOKEN_FILE is not readable"
  WORKER_TOKEN_VALUE="$(trim_whitespace "$(cat "${DISPATCH_WORKER_TOKEN_FILE}")")"
else
  WORKER_TOKEN_VALUE="$(trim_whitespace "${DISPATCH_WORKER_TOKEN}")"
fi
[[ -n "$WORKER_TOKEN_VALUE" ]] || die "worker bearer token must not be empty"
if [[ "$WORKER_TOKEN_VALUE" =~ [[:space:]] ]]; then
  die "worker bearer token must not contain whitespace"
fi

DISPATCH_MCP_BIN="${DISPATCH_MCP_BIN:-dispatch-mcp}"
MCP_BIN_PATH="$(command -v "$DISPATCH_MCP_BIN" 2>/dev/null || true)"
[[ -n "$MCP_BIN_PATH" && -x "$MCP_BIN_PATH" ]] || die "DISPATCH_MCP_BIN is not executable: ${DISPATCH_MCP_BIN}"

TAILSCALE_USERSPACE_NETWORKING="${TAILSCALE_USERSPACE_NETWORKING:-auto}"
TAILSCALE_SOCKS5_PORT="${TAILSCALE_SOCKS5_PORT:-1055}"
TAILSCALE_HTTP_PROXY_PORT="${TAILSCALE_HTTP_PROXY_PORT:-1056}"
TAILSCALE_UP_TIMEOUT_SECS="${TAILSCALE_UP_TIMEOUT_SECS:-30}"
DISPATCH_HTTP_TIMEOUT_SECS="${DISPATCH_HTTP_TIMEOUT_SECS:-15}"

validate_positive_int "TAILSCALE_SOCKS5_PORT" "$TAILSCALE_SOCKS5_PORT"
validate_positive_int "TAILSCALE_HTTP_PROXY_PORT" "$TAILSCALE_HTTP_PROXY_PORT"
validate_positive_int "TAILSCALE_UP_TIMEOUT_SECS" "$TAILSCALE_UP_TIMEOUT_SECS"
validate_positive_int "DISPATCH_HTTP_TIMEOUT_SECS" "$DISPATCH_HTTP_TIMEOUT_SECS"

# ---------------------------------------------------------------------------
# 2. Join approved tailnet (kernel TUN or automatic userspace fallback)
# ---------------------------------------------------------------------------

TS_STATE_DIR="${TAILSCALE_STATE_DIR:-${TMP_WORK_DIR}/tailscale-state}"
mkdir -p "$TS_STATE_DIR"
TS_SOCKET="${TS_STATE_DIR}/tailscaled.sock"
TS_LOG="${TS_STATE_DIR}/tailscaled.log"

USE_USERSPACE=0
case "$TAILSCALE_USERSPACE_NETWORKING" in
  1|true|yes)
    USE_USERSPACE=1
    ;;
  0|false|no)
    [[ -c /dev/net/tun && -w /dev/net/tun ]] || die "/dev/net/tun is unavailable and userspace networking was disabled"
    USE_USERSPACE=0
    ;;
  auto)
    if [[ ! -c /dev/net/tun || ! -w /dev/net/tun ]]; then
      USE_USERSPACE=1
    fi
    ;;
  *)
    die "TAILSCALE_USERSPACE_NETWORKING must be auto, 1, or 0"
    ;;
esac

if ! tailscale --socket="$TS_SOCKET" status >/dev/null 2>&1; then
  TSD_ARGS=(
    "--state=${TS_STATE_DIR}/tailscaled.state"
    "--socket=${TS_SOCKET}"
  )
  if (( USE_USERSPACE == 1 )); then
    log_info "Starting tailscaled with userspace networking fallback (no /dev/net/tun)"
    TSD_ARGS+=(
      "--tun=userspace-networking"
      "--socks5-server=127.0.0.1:${TAILSCALE_SOCKS5_PORT}"
      "--outbound-http-proxy-listen=127.0.0.1:${TAILSCALE_HTTP_PROXY_PORT}"
    )
  else
    log_info "Starting tailscaled with kernel TUN device"
  fi

  nohup tailscaled "${TSD_ARGS[@]}" >"$TS_LOG" 2>&1 </dev/null &

  ready=0
  for (( i = 0; i < TAILSCALE_UP_TIMEOUT_SECS * 2; i++ )); do
    if [[ -S "$TS_SOCKET" ]]; then
      ready=1
      break
    fi
    sleep 0.5
  done
  (( ready == 1 )) || die "tailscaled socket did not become ready within ${TAILSCALE_UP_TIMEOUT_SECS}s"
fi

TS_UP_ARGS=(
  "--socket=${TS_SOCKET}"
  "up"
  "--auth-key=file:${AUTHKEY_TMP_FILE}"
  "--accept-dns=true"
  "--timeout=${TAILSCALE_UP_TIMEOUT_SECS}s"
)
if [[ -n "${DISPATCH_TAILSCALE_HOSTNAME:-}" ]]; then
  TS_HOSTNAME="$(trim_whitespace "${DISPATCH_TAILSCALE_HOSTNAME}")"
  [[ "$TS_HOSTNAME" =~ ^[a-zA-Z0-9][a-zA-Z0-9-]{0,62}$ ]] || die "DISPATCH_TAILSCALE_HOSTNAME contains invalid characters"
  TS_UP_ARGS+=("--hostname=${TS_HOSTNAME}")
fi

log_info "Joining tailnet via ephemeral scoped authkey"
tailscale "${TS_UP_ARGS[@]}" >/dev/null
rm -f "$AUTHKEY_TMP_FILE"
AUTHKEY_TMP_FILE=""

if ! tailscale --socket="$TS_SOCKET" status >/dev/null 2>&1; then
  die "tailscale status check failed after tailscale up"
fi
log_info "Tailnet connection established"

# ---------------------------------------------------------------------------
# 3. Verify Dispatch HTTPS /healthz and authenticated /api/v1/worker/me
# ---------------------------------------------------------------------------

CURL_COMMON_ARGS=(
  "--fail"
  "--silent"
  "--show-error"
  "--max-time" "$DISPATCH_HTTP_TIMEOUT_SECS"
)
if [[ "$SERVER_URL" == https://* ]]; then
  CURL_COMMON_ARGS+=("--proto" "=https" "--tlsv1.2")
else
  CURL_COMMON_ARGS+=("--proto" "=http,https")
fi

if (( USE_USERSPACE == 1 )); then
  export HTTPS_PROXY="http://127.0.0.1:${TAILSCALE_HTTP_PROXY_PORT}"
  export HTTP_PROXY="http://127.0.0.1:${TAILSCALE_HTTP_PROXY_PORT}"
  export ALL_PROXY="socks5h://127.0.0.1:${TAILSCALE_SOCKS5_PORT}"
fi

log_info "Verifying Dispatch liveness at ${SERVER_URL}/healthz"
HEALTH_RESP="$(curl "${CURL_COMMON_ARGS[@]}" "${SERVER_URL}/healthz")"
if [[ "$HEALTH_RESP" != *'"status":"ok"'* && "$HEALTH_RESP" != *'"status": "ok"'* ]]; then
  die "unexpected /healthz response payload"
fi

# Pass Authorization header via a 0600 curl config file so the token never appears in argv or logs.
CURL_CFG_TMP_FILE="${TMP_WORK_DIR}/curl-auth.cfg"
printf 'header = "Authorization: Bearer %s"\n' "$WORKER_TOKEN_VALUE" > "$CURL_CFG_TMP_FILE"
chmod 600 "$CURL_CFG_TMP_FILE"

log_info "Verifying worker authentication at ${SERVER_URL}/api/v1/worker/me"
ME_RESP="$(curl "${CURL_COMMON_ARGS[@]}" --config "$CURL_CFG_TMP_FILE" "${SERVER_URL}/api/v1/worker/me")"
rm -f "$CURL_CFG_TMP_FILE"
CURL_CFG_TMP_FILE=""

if [[ "$ME_RESP" != *'"agent_id"'* ]]; then
  die "unexpected /api/v1/worker/me response payload"
fi
log_info "Worker bearer authentication verified"

# ---------------------------------------------------------------------------
# 4. Verify local static `dispatch-mcp` responds cleanly to MCP `initialize`
# ---------------------------------------------------------------------------

log_info "Verifying local dispatch-mcp stdio initialize handshake (${MCP_BIN_PATH})"
MCP_INIT_PAYLOAD='{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"cursor-tailnet-bootstrap","version":"1.0.0"}}}'
MCP_NOTIF_PAYLOAD='{"jsonrpc":"2.0","method":"notifications/initialized"}'

MCP_STDERR_FILE="${TMP_WORK_DIR}/dispatch-mcp.stderr"
if (( HAS_TOK_FILE == 1 )); then
  MCP_STDOUT="$(
    printf '%s\n%s\n' "$MCP_INIT_PAYLOAD" "$MCP_NOTIF_PAYLOAD" \
      | env -u DISPATCH_WORKER_TOKEN \
        DISPATCH_SERVER_URL="$SERVER_URL" \
        DISPATCH_WORKER_TOKEN_FILE="$DISPATCH_WORKER_TOKEN_FILE" \
        "$MCP_BIN_PATH" 2>"$MCP_STDERR_FILE"
  )"
else
  MCP_STDOUT="$(
    printf '%s\n%s\n' "$MCP_INIT_PAYLOAD" "$MCP_NOTIF_PAYLOAD" \
      | env -u DISPATCH_WORKER_TOKEN_FILE \
        DISPATCH_SERVER_URL="$SERVER_URL" \
        DISPATCH_WORKER_TOKEN="$WORKER_TOKEN_VALUE" \
        "$MCP_BIN_PATH" 2>"$MCP_STDERR_FILE"
  )"
fi

FIRST_LINE="$(printf '%s\n' "$MCP_STDOUT" | head -n 1)"
if [[ "$FIRST_LINE" != *'"jsonrpc":"2.0"'* || "$FIRST_LINE" != *'"dispatch-mcp"'* ]]; then
  die "dispatch-mcp initialize failed to return a clean JSON-RPC response on stdout"
fi
if [[ "$MCP_STDOUT" == *"$WORKER_TOKEN_VALUE"* ]] || grep -Fq "$WORKER_TOKEN_VALUE" "$MCP_STDERR_FILE" 2>/dev/null; then
  die "dispatch-mcp output unexpectedly contained worker token material"
fi
unset WORKER_TOKEN_VALUE

log_info "Bootstrap complete: tailnet active, Dispatch API verified, and dispatch-mcp stdio healthy"
