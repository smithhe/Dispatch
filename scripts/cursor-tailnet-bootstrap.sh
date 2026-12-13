#!/usr/bin/env bash
# Generic Cursor-managed Cloud VM Tailnet & Dispatch MCP Bootstrap Script.
#
# Joins an approved Tailscale tailnet using an ephemeral scoped authkey (with automatic
# userspace-networking fallback when /dev/net/tun is unavailable), verifies HTTPS connectivity
# to Dispatch (/healthz and authenticated /api/v1/worker/me without logging credentials or
# exposing secrets in process argv), and validates that the local static `dispatch-mcp` stdio
# binary completes MCP `initialize` and `dispatch_status` against Dispatch.
#
# Required environment variables:
#   TAILSCALE_AUTHKEY            (or TAILSCALE_AUTHKEY_FILE) Ephemeral scoped Tailscale authkey
#   DISPATCH_SERVER_URL          HTTPS URL of the Dispatch server reachable over the tailnet
#   DISPATCH_WORKER_TOKEN        (or DISPATCH_WORKER_TOKEN_FILE) Short-lived worker bearer token
#
# Optional environment variables:
#   DISPATCH_MCP_BIN             Path or name of the static dispatch-mcp binary (default: dispatch-mcp)
#   DISPATCH_TAILSCALE_HOSTNAME  Optional hostname registered on the tailnet
#   TAILSCALE_STATE_DIR          Runtime state dir for tailscaled (default: ${XDG_RUNTIME_DIR:-/tmp}/dispatch-tailscale-state-$(id -u))
#   DISPATCH_PROXY_ENV_FILE      Path to write userspace proxy env exports (default: ${TAILSCALE_STATE_DIR}/proxy.env)
#   TAILSCALE_USERSPACE_NETWORKING  "auto" (default), "1" (force userspace), or "0" (require TUN)
#   TAILSCALE_SOCKS5_PORT        Local SOCKS5 port in userspace mode (default: 1055)
#   TAILSCALE_HTTP_PROXY_PORT    Local HTTP proxy port in userspace mode (default: 1056)
#   TAILSCALE_UP_TIMEOUT_SECS    Timeout waiting for tailscale up/status (default: 30)
#   DISPATCH_HTTP_TIMEOUT_SECS   Per-request curl and MCP probe timeout in seconds (default: 15)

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

is_loopback_url() {
  local raw="$1"
  [[ "$raw" =~ ^https?://(127\.0\.0\.1|localhost|\[::1\])(:[0-9]+)?(/.*)?$ ]]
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

validate_worker_token() {
  local token="$1"
  local saved_lc_all="${LC_ALL-}"
  local had_lc_all=0
  if [[ "${LC_ALL+x}" == "x" ]]; then
    had_lc_all=1
  fi
  LC_ALL=C
  [[ -n "$token" ]] || die "worker bearer token must not be empty"
  if [[ ! "$token" =~ ^[!-~]+$ ]] || [[ "$token" == *\"* ]] || [[ "$token" == *\\* ]]; then
    if (( had_lc_all == 1 )); then
      LC_ALL="$saved_lc_all"
    else
      unset LC_ALL
    fi
    die "worker bearer token must contain only printable ASCII graphic characters without quotes, backslashes, whitespace, or control chars"
  fi
  if (( had_lc_all == 1 )); then
    LC_ALL="$saved_lc_all"
  else
    unset LC_ALL
  fi
}

trim_whitespace() {
  local value="$1"
  value="${value#"${value%%[![:space:]]*}"}"
  value="${value%"${value##*[![:space:]]}"}"
  printf '%s' "$value"
}

tailscale_daemon_alive() {
  local sock="$1"
  local status_json
  [[ -S "$sock" ]] || return 1
  # Bound the status probe so a wedged socket cannot hang the startup wait loop indefinitely.
  # `tailscale status --json` exits non-zero when NeedsLogin/Stopped, yet still emits valid JSON
  # containing BackendState whenever a live tailscaled daemon answers on the socket.
  if command -v timeout >/dev/null 2>&1; then
    status_json="$(timeout 3 tailscale --socket="$sock" status --json 2>/dev/null || true)"
  else
    status_json="$(tailscale --socket="$sock" status --json 2>/dev/null || true)"
  fi
  [[ "$status_json" == *'"BackendState"'* ]]
}

# ---------------------------------------------------------------------------
# 1. Validate required environment variables & tools (never echoing secrets)
# ---------------------------------------------------------------------------

# Ensure non-login Debian/Ubuntu shells can locate `/usr/sbin/tailscaled` and user-installed bins.
export PATH="${HOME:+${HOME}/.local/bin:}${PATH}:/usr/sbin:/sbin"

require_cmd curl
require_cmd tailscale
require_cmd tailscaled

# Ephemeral directory strictly for short-lived secret files & scratch output; cleaned on exit.
TMP_WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/dispatch-cursor-bootstrap.XXXXXX")"
AUTHKEY_TMP_FILE=""
CURL_CFG_TMP_FILE=""
TOKEN_TMP_FILE=""
PROXY_ENV_TMP_FILE=""
PENDING_TSD_PID=""
TS_SOCKET=""
TS_MODE_FILE=""
MCP_PID=""

stop_mcp_process() {
  local pid="$1"
  local i
  [[ -n "$pid" ]] || return 0
  if ! kill -0 "$pid" 2>/dev/null; then
    wait "$pid" 2>/dev/null || true
    return 0
  fi
  kill "$pid" 2>/dev/null || true
  for (( i = 0; i < 10; i++ )); do
    if ! kill -0 "$pid" 2>/dev/null; then
      wait "$pid" 2>/dev/null || true
      return 0
    fi
    sleep 0.1
  done
  kill -KILL "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}

cleanup_secrets() {
  if [[ -n "$AUTHKEY_TMP_FILE" && -f "$AUTHKEY_TMP_FILE" ]]; then
    rm -f "$AUTHKEY_TMP_FILE"
  fi
  if [[ -n "$CURL_CFG_TMP_FILE" && -f "$CURL_CFG_TMP_FILE" ]]; then
    rm -f "$CURL_CFG_TMP_FILE"
  fi
  if [[ -n "$TOKEN_TMP_FILE" && -f "$TOKEN_TMP_FILE" ]]; then
    rm -f "$TOKEN_TMP_FILE"
  fi
  if [[ -n "$PROXY_ENV_TMP_FILE" && -f "$PROXY_ENV_TMP_FILE" ]]; then
    rm -f "$PROXY_ENV_TMP_FILE"
  fi
  if [[ -n "$PENDING_TSD_PID" ]]; then
    stop_mcp_process "$PENDING_TSD_PID"
    PENDING_TSD_PID=""
    if [[ -n "$TS_SOCKET" ]]; then
      rm -f "$TS_SOCKET"
    fi
    if [[ -n "$TS_MODE_FILE" ]]; then
      rm -f "$TS_MODE_FILE"
    fi
  fi
  if [[ -n "$TMP_WORK_DIR" && -d "$TMP_WORK_DIR" ]]; then
    rm -rf "$TMP_WORK_DIR"
  fi
  if [[ -n "$MCP_PID" ]]; then
    stop_mcp_process "$MCP_PID"
    MCP_PID=""
  fi
}
trap cleanup_secrets EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 141' PIPE
trap 'exit 143' TERM

# Resolve Tailscale authkey (env or file, never both) and immediately scrub from environment.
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
  TS_KEY_VALUE="$(trim_whitespace "$(<"${TAILSCALE_AUTHKEY_FILE}")")"
else
  TS_KEY_VALUE="$(trim_whitespace "${TAILSCALE_AUTHKEY}")"
fi
unset TAILSCALE_AUTHKEY
[[ -n "$TS_KEY_VALUE" ]] || die "Tailscale authkey must not be empty"
printf '%s\n' "$TS_KEY_VALUE" > "$AUTHKEY_TMP_FILE"
chmod 600 "$AUTHKEY_TMP_FILE"
unset TS_KEY_VALUE

# Resolve Dispatch server URL.
RAW_SERVER_URL="$(trim_whitespace "${DISPATCH_SERVER_URL:-}")"
validate_server_url "$RAW_SERVER_URL"
SERVER_URL="${RAW_SERVER_URL%/}"

# Resolve Dispatch worker bearer token (env or file, never both) and scrub env var before
# spawning any child process (including tailscaled and dispatch-mcp).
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
  WORKER_TOKEN_VALUE="$(trim_whitespace "$(<"${DISPATCH_WORKER_TOKEN_FILE}")")"
  MCP_TOKEN_FILE_PATH="${DISPATCH_WORKER_TOKEN_FILE}"
else
  WORKER_TOKEN_VALUE="$(trim_whitespace "${DISPATCH_WORKER_TOKEN}")"
  TOKEN_TMP_FILE="${TMP_WORK_DIR}/worker-token"
  MCP_TOKEN_FILE_PATH="$TOKEN_TMP_FILE"
fi
unset DISPATCH_WORKER_TOKEN
validate_worker_token "$WORKER_TOKEN_VALUE"

if [[ -n "$TOKEN_TMP_FILE" ]]; then
  printf '%s\n' "$WORKER_TOKEN_VALUE" > "$TOKEN_TMP_FILE"
  chmod 600 "$TOKEN_TMP_FILE"
fi

DISPATCH_MCP_BIN="${DISPATCH_MCP_BIN:-dispatch-mcp}"
MCP_BIN_PATH="$(command -v "$DISPATCH_MCP_BIN" 2>/dev/null || true)"
if [[ -z "$MCP_BIN_PATH" && "$DISPATCH_MCP_BIN" == "dispatch-mcp" && -n "${HOME:-}" && -f "${HOME}/.local/bin/dispatch-mcp" && -x "${HOME}/.local/bin/dispatch-mcp" ]]; then
  MCP_BIN_PATH="${HOME}/.local/bin/dispatch-mcp"
fi
[[ -n "$MCP_BIN_PATH" && -f "$MCP_BIN_PATH" && -x "$MCP_BIN_PATH" ]] || die "DISPATCH_MCP_BIN is not an executable file: ${DISPATCH_MCP_BIN}"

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

# Persistent runtime state directory OUTSIDE TMP_WORK_DIR, placed as a single UID-scoped leaf
# directly under $XDG_RUNTIME_DIR (or sticky /tmp) and checked against symlink/ownership spoofing.
TS_STATE_DIR="${TAILSCALE_STATE_DIR:-${XDG_RUNTIME_DIR:-/tmp}/dispatch-tailscale-state-$(id -u)}"
if [[ -L "$TS_STATE_DIR" ]]; then
  die "TAILSCALE_STATE_DIR must not be a symlink: ${TS_STATE_DIR}"
fi
mkdir -p "$TS_STATE_DIR"
if [[ ! -d "$TS_STATE_DIR" || -L "$TS_STATE_DIR" || ! -O "$TS_STATE_DIR" ]]; then
  die "TAILSCALE_STATE_DIR must be an owned, non-symlink directory: ${TS_STATE_DIR}"
fi
chmod 700 "$TS_STATE_DIR"
TS_SOCKET="${TS_STATE_DIR}/tailscaled.sock"
TS_LOG="${TS_STATE_DIR}/tailscaled.log"
TS_MODE_FILE="${TS_STATE_DIR}/daemon.mode"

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
    if (( $(id -u) != 0 )) || [[ ! -c /dev/net/tun || ! -w /dev/net/tun ]]; then
      USE_USERSPACE=1
    fi
    ;;
  *)
    die "TAILSCALE_USERSPACE_NETWORKING must be auto, 1, or 0"
    ;;
esac

if (( USE_USERSPACE == 1 )); then
  REQUESTED_MODE_SPEC="userspace:${TAILSCALE_SOCKS5_PORT}:${TAILSCALE_HTTP_PROXY_PORT}"
else
  REQUESTED_MODE_SPEC="tun"
fi

if ! tailscale_daemon_alive "$TS_SOCKET"; then
  if [[ -e "$TS_SOCKET" || -L "$TS_SOCKET" ]]; then
    rm -f "$TS_SOCKET"
  fi
  if [[ -e "$TS_MODE_FILE" || -L "$TS_MODE_FILE" ]]; then
    rm -f "$TS_MODE_FILE"
  fi
  TSD_ARGS=(
    "--state=${TS_STATE_DIR}/tailscaled.state"
    "--socket=${TS_SOCKET}"
  )
  if (( USE_USERSPACE == 1 )); then
    log_info "Starting tailscaled with userspace networking mode (no root/kernel TUN)"
    TSD_ARGS+=(
      "--tun=userspace-networking"
      "--socks5-server=127.0.0.1:${TAILSCALE_SOCKS5_PORT}"
      "--outbound-http-proxy-listen=127.0.0.1:${TAILSCALE_HTTP_PROXY_PORT}"
    )
  else
    log_info "Starting tailscaled with kernel TUN device"
  fi

  nohup tailscaled "${TSD_ARGS[@]}" >"$TS_LOG" 2>&1 </dev/null &
  TSD_PID=$!
  PENDING_TSD_PID="$TSD_PID"

  ready=0
  deadline=$((SECONDS + TAILSCALE_UP_TIMEOUT_SECS))
  while (( SECONDS < deadline )); do
    if ! kill -0 "$TSD_PID" 2>/dev/null; then
      PENDING_TSD_PID=""
      die "tailscaled exited prematurely while starting (check ${TS_LOG})"
    fi
    if tailscale_daemon_alive "$TS_SOCKET"; then
      ready=1
      break
    fi
    sleep 0.5
  done
  if (( ready == 0 )); then
    stop_mcp_process "$TSD_PID"
    PENDING_TSD_PID=""
    rm -f "$TS_SOCKET" "$TS_MODE_FILE"
    die "tailscaled did not become ready within ${TAILSCALE_UP_TIMEOUT_SECS}s (check ${TS_LOG})"
  fi
  printf '%s\n' "$REQUESTED_MODE_SPEC" > "$TS_MODE_FILE"
  chmod 600 "$TS_MODE_FILE"
  PENDING_TSD_PID=""
else
  if [[ ! -f "$TS_MODE_FILE" || -L "$TS_MODE_FILE" || ! -O "$TS_MODE_FILE" ]]; then
    die "running tailscaled at ${TS_SOCKET} is missing a valid owned daemon.mode file (${TS_MODE_FILE}); stop the unmanaged daemon or specify a dedicated TAILSCALE_STATE_DIR"
  fi
  EXISTING_MODE_SPEC="$(trim_whitespace "$(<"$TS_MODE_FILE")")"
  if [[ -z "$EXISTING_MODE_SPEC" || "$EXISTING_MODE_SPEC" != "$REQUESTED_MODE_SPEC" ]]; then
    die "running tailscaled at ${TS_SOCKET} uses mode '${EXISTING_MODE_SPEC:-unknown}', which conflicts with requested '${REQUESTED_MODE_SPEC}'"
  fi
  log_info "Reusing running tailscaled daemon at ${TS_SOCKET} (${EXISTING_MODE_SPEC})"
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
# 3. Configure userspace proxy env (persisted safely for downstream shells) &
#    verify Dispatch HTTPS /healthz and authenticated /api/v1/worker/me
# ---------------------------------------------------------------------------

PROXY_ENV_FILE="${DISPATCH_PROXY_ENV_FILE:-${TS_STATE_DIR}/proxy.env}"
LOOPBACK_NO_PROXY="127.0.0.1,localhost,::1"

if (( USE_USERSPACE == 1 )); then
  EXISTING_NO_PROXY="${NO_PROXY:-${no_proxy:-}}"
  COMBINED_NO_PROXY="${LOOPBACK_NO_PROXY}${EXISTING_NO_PROXY:+,${EXISTING_NO_PROXY}}"
  PROXY_ENV_DIR="$(dirname "$PROXY_ENV_FILE")"
  if [[ -L "$PROXY_ENV_DIR" ]]; then
    die "DISPATCH_PROXY_ENV_FILE parent directory must not be a symlink: ${PROXY_ENV_DIR}"
  fi
  mkdir -p "$PROXY_ENV_DIR"
  if [[ ! -d "$PROXY_ENV_DIR" || -L "$PROXY_ENV_DIR" ]] || [[ ! -O "$PROXY_ENV_DIR" && ! -k "$PROXY_ENV_DIR" ]]; then
    die "DISPATCH_PROXY_ENV_FILE parent directory must be an owned or sticky non-symlink directory: ${PROXY_ENV_DIR}"
  fi
  if [[ -L "$PROXY_ENV_FILE" || -d "$PROXY_ENV_FILE" ]] || { [[ -e "$PROXY_ENV_FILE" ]] && [[ ! -f "$PROXY_ENV_FILE" || ! -O "$PROXY_ENV_FILE" ]]; }; then
    die "DISPATCH_PROXY_ENV_FILE must be an owned, non-symlink regular file: ${PROXY_ENV_FILE}"
  fi
  HTTP_PROXY_URL="http://127.0.0.1:${TAILSCALE_HTTP_PROXY_PORT}"
  ALL_PROXY_URL="socks5h://127.0.0.1:${TAILSCALE_SOCKS5_PORT}"
  PROXY_ENV_TMP_FILE="$(mktemp "${PROXY_ENV_DIR}/.proxy.env.XXXXXX")"
  chmod 600 "$PROXY_ENV_TMP_FILE"
  {
    printf 'export HTTP_PROXY=%q\n' "$HTTP_PROXY_URL"
    printf 'export http_proxy=%q\n' "$HTTP_PROXY_URL"
    printf 'export HTTPS_PROXY=%q\n' "$HTTP_PROXY_URL"
    printf 'export https_proxy=%q\n' "$HTTP_PROXY_URL"
    printf 'export ALL_PROXY=%q\n' "$ALL_PROXY_URL"
    printf 'export all_proxy=%q\n' "$ALL_PROXY_URL"
    printf 'export NO_PROXY=%q\n' "$COMBINED_NO_PROXY"
    printf 'export no_proxy=%q\n' "$COMBINED_NO_PROXY"
  } > "$PROXY_ENV_TMP_FILE"
  if [[ -L "$PROXY_ENV_FILE" || -d "$PROXY_ENV_FILE" ]]; then
    die "DISPATCH_PROXY_ENV_FILE cannot replace a symlink or directory: ${PROXY_ENV_FILE}"
  fi
  mv -f "$PROXY_ENV_TMP_FILE" "$PROXY_ENV_FILE"
  PROXY_ENV_TMP_FILE=""
  log_info "Persisted userspace Tailscale proxy settings to ${PROXY_ENV_FILE} (source before invoking dispatch-mcp)"
  if ! is_loopback_url "$SERVER_URL"; then
    export HTTP_PROXY="$HTTP_PROXY_URL"
    export http_proxy="$HTTP_PROXY_URL"
    export HTTPS_PROXY="$HTTP_PROXY_URL"
    export https_proxy="$HTTP_PROXY_URL"
    export ALL_PROXY="$ALL_PROXY_URL"
    export all_proxy="$ALL_PROXY_URL"
    export NO_PROXY="${COMBINED_NO_PROXY}"
    export no_proxy="${COMBINED_NO_PROXY}"
  fi
fi

CURL_COMMON_ARGS=(
  "--fail"
  "--silent"
  "--show-error"
  "--max-time" "$DISPATCH_HTTP_TIMEOUT_SECS"
  "--noproxy" "$LOOPBACK_NO_PROXY"
)
if [[ "$SERVER_URL" == https://* ]]; then
  CURL_COMMON_ARGS+=("--proto" "=https" "--tlsv1.2")
else
  CURL_COMMON_ARGS+=("--proto" "=http,https")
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
#    and live `dispatch_status` (keeping stdin open until both responses arrive)
# ---------------------------------------------------------------------------

log_info "Verifying local dispatch-mcp stdio initialize + dispatch_status (${MCP_BIN_PATH})"
MCP_INIT_PAYLOAD='{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"cursor-tailnet-bootstrap","version":"1.0.0"}}}'
MCP_NOTIF_PAYLOAD='{"jsonrpc":"2.0","method":"notifications/initialized"}'
MCP_STATUS_PAYLOAD='{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"dispatch_status","arguments":{}}}'

MCP_STDERR_FILE="${TMP_WORK_DIR}/dispatch-mcp.stderr"
coproc MCP_PROC {
  unset DISPATCH_WORKER_TOKEN TAILSCALE_AUTHKEY
  export DISPATCH_SERVER_URL="$SERVER_URL"
  export DISPATCH_WORKER_TOKEN_FILE="$MCP_TOKEN_FILE_PATH"
  exec "$MCP_BIN_PATH" 2>"$MCP_STDERR_FILE"
}
MCP_PID="${MCP_PROC_PID:-}"
MCP_OUT_FD="${MCP_PROC[0]:-}"
MCP_IN_FD="${MCP_PROC[1]:-}"
if [[ -z "$MCP_PID" || -z "$MCP_OUT_FD" || -z "$MCP_IN_FD" ]]; then
  die "failed to start dispatch-mcp coprocess"
fi

printf '%s\n' "$MCP_INIT_PAYLOAD" >&"$MCP_IN_FD"
if ! IFS= read -r -t "$DISPATCH_HTTP_TIMEOUT_SECS" -u "$MCP_OUT_FD" FIRST_LINE; then
  die "dispatch-mcp did not respond to initialize within ${DISPATCH_HTTP_TIMEOUT_SECS}s"
fi

printf '%s\n%s\n' "$MCP_NOTIF_PAYLOAD" "$MCP_STATUS_PAYLOAD" >&"$MCP_IN_FD"
if ! IFS= read -r -t "$DISPATCH_HTTP_TIMEOUT_SECS" -u "$MCP_OUT_FD" SECOND_LINE; then
  die "dispatch-mcp did not respond to dispatch_status within ${DISPATCH_HTTP_TIMEOUT_SECS}s"
fi

# Close stdin to trigger clean EOF shutdown, then wait up to DISPATCH_HTTP_TIMEOUT_SECS
# before closing stdout so late shutdown writes cannot trigger SIGPIPE.
exec {MCP_IN_FD}>&-

MCP_EXITED=0
mcp_deadline=$((SECONDS + DISPATCH_HTTP_TIMEOUT_SECS))
while (( SECONDS < mcp_deadline )); do
  if ! kill -0 "$MCP_PID" 2>/dev/null; then
    MCP_EXITED=1
    break
  fi
  sleep 0.1
done
if (( MCP_EXITED == 0 )); then
  stop_mcp_process "$MCP_PID"
  MCP_PID=""
  exec {MCP_OUT_FD}<&-
  die "dispatch-mcp did not exit cleanly on EOF within ${DISPATCH_HTTP_TIMEOUT_SECS}s"
fi
if ! wait "$MCP_PID"; then
  MCP_PID=""
  exec {MCP_OUT_FD}<&-
  die "dispatch-mcp exited with non-zero status on EOF shutdown"
fi
MCP_PID=""
exec {MCP_OUT_FD}<&-

if [[ "$FIRST_LINE" != *'"jsonrpc":"2.0"'* \
   || "$FIRST_LINE" != *'"id":1'* \
   || "$FIRST_LINE" != *'"result"'* \
   || "$FIRST_LINE" == *'"error"'* \
   || "$FIRST_LINE" != *'"dispatch-mcp"'* ]]; then
  die "dispatch-mcp initialize failed to return a clean JSON-RPC response on stdout"
fi

# `dispatch_status` wraps its JSON payload inside `content[0].text`, so inner quotes are JSON-escaped.
if [[ "$SECOND_LINE" != *'"jsonrpc":"2.0"'* \
   || "$SECOND_LINE" != *'"id":2'* \
   || "$SECOND_LINE" != *'"result"'* \
   || "$SECOND_LINE" == *'"error"'* \
   || "$SECOND_LINE" == *'"isError":true'* \
   || "$SECOND_LINE" != *'\"service\":\"dispatch-server\"'* ]]; then
  die "dispatch-mcp dispatch_status failed to verify live Dispatch server reachability"
fi

# In-process Bash leak check avoids exposing WORKER_TOKEN_VALUE in external command argv.
MCP_STDERR_CONTENT=""
if [[ -f "$MCP_STDERR_FILE" ]]; then
  MCP_STDERR_CONTENT="$(<"$MCP_STDERR_FILE")"
fi
if [[ "$FIRST_LINE" == *"$WORKER_TOKEN_VALUE"* \
   || "$SECOND_LINE" == *"$WORKER_TOKEN_VALUE"* \
   || "$MCP_STDERR_CONTENT" == *"$WORKER_TOKEN_VALUE"* ]]; then
  die "dispatch-mcp output unexpectedly contained worker token material"
fi
unset WORKER_TOKEN_VALUE MCP_STDERR_CONTENT

log_info "Bootstrap complete: tailnet active (${TS_STATE_DIR}), Dispatch API verified, and dispatch-mcp stdio healthy"
