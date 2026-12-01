#!/usr/bin/env bash
# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.
#
# icepeek.sh — start or stop the icepeek REST catalog server
#
#   ./icepeek.sh start   launch the server and print the URL it is listening on
#   ./icepeek.sh stop    gracefully shut down the running server
#
# The URL printed by 'start' goes to stdout; status messages go to stderr,
# so the URL can be captured cleanly:
#
#   URL=$(./icepeek.sh start)
#
# Configuration is read from environment variables (same as the server):
#
#   ICEPEEK_CATALOG_CONFIG   path to config.yaml   (default: <project>/config.yaml)
#   ICEPEEK_HOST             bind address           (default: 0.0.0.0)
#   ICEPEEK_PORT             bind port              (default: 8080)

set -euo pipefail

# ---------------------------------------------------------------------------
# Paths and defaults
# ---------------------------------------------------------------------------

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PID_FILE="$ROOT/.server.pid"
LOG_FILE="$ROOT/server.log"

HOST="${ICEPEEK_HOST:-0.0.0.0}"
PORT="${ICEPEEK_PORT:-8080}"
ICEPEEK_CATALOG_CONFIG="${ICEPEEK_CATALOG_CONFIG:-$ROOT/config.yaml}"
export ICEPEEK_CATALOG_CONFIG

# Use 'localhost' in the printed URL when binding to all interfaces.
[[ "$HOST" == "0.0.0.0" || "$HOST" == "::" ]] && DISPLAY_HOST="localhost" || DISPLAY_HOST="$HOST"
BASE_URL="http://$DISPLAY_HOST:$PORT"

READY_TIMEOUT=300  # seconds to wait for the server to accept connections
STOP_TIMEOUT=10    # seconds to wait for graceful shutdown before SIGKILL

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

find_executable() {
    local venv_bin="$ROOT/.venv/bin/icepeek"
    if [[ -x "$venv_bin" ]]; then
        echo "$venv_bin"
    elif command -v icepeek &>/dev/null; then
        echo "icepeek"
    else
        echo "No 'icepeek' executable found." \
             "Run: python3 -m venv .venv && .venv/bin/pip install -e ." >&2
        exit 1
    fi
}

is_running() {
    kill -0 "$1" 2>/dev/null
}

_count_expected_tables() {
    local py="${ROOT}/.venv/bin/python3"
    [[ -x "$py" ]] || py="python3"
    "$py" - "$ICEPEEK_CATALOG_CONFIG" 2>/dev/null <<'PYEOF'
import sys
from pathlib import Path
import yaml
cfg = yaml.safe_load(open(sys.argv[1]))
seen = set()
for cat in cfg.get("catalogs", []):
    base = Path(cat.get("base_path", "."))
    for t in cat.get("tables", []):
        ns = "/".join(t.get("namespace", []))
        rel = t.get("path", (ns + "/" if ns else "") + t["name"])
        seen.add(str((base / rel).resolve()))
    if cat.get("autoload") and base.exists():
        for p in base.rglob("metadata/*.metadata.json"):
            seen.add(str(p.parent.parent.resolve()))
print(len(seen))
PYEOF
}

wait_until_ready() {
    local total="${1:-0}"
    local deadline=$(( $(date +%s) + READY_TIMEOUT ))
    local log_pos=1 done=0

    while (( $(date +%s) < deadline )); do
        if curl -sf "$BASE_URL/readyz" >/dev/null 2>&1; then
            printf '\r\033[K' >&2
            return 0
        fi
        if [[ -f "$LOG_FILE" ]]; then
            while IFS= read -r line; do
                log_pos=$(( log_pos + 1 ))
                if [[ "$line" == *"Preloading manifests for "* ]]; then
                    local key="${line##*Preloading manifests for }"
                    local name="${key##*__}"; name="${name%% *}"
                    local pct=0; [[ $total -gt 0 ]] && pct=$(( done * 100 / total ))
                    printf '\r\033[K  [%3d%%] ingesting %s…' "$pct" "$name" >&2
                elif [[ "$line" == *"Preloaded "* && "$line" == *"file entries for"* ]]; then
                    done=$(( done + 1 ))
                    local pct=0; [[ $total -gt 0 ]] && pct=$(( done * 100 / total ))
                    printf '\r\033[K  [%3d%%] %d/%d tables ingested' "$pct" "$done" "$total" >&2
                fi
            done < <(tail -n +"$log_pos" "$LOG_FILE" 2>/dev/null)
        fi
        sleep 0.5
    done
    printf '\r\033[K' >&2
    return 1
}

# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------

cmd_start() {
    # Guard against double-start.
    if [[ -f "$PID_FILE" ]]; then
        local pid
        pid=$(<"$PID_FILE")
        if is_running "$pid"; then
            echo "Server already running (pid $pid) at $BASE_URL" >&2
            exit 1
        fi
        rm -f "$PID_FILE"   # stale PID from a previous crash
    fi

    local exe
    exe=$(find_executable)

    local total
    total=$(_count_expected_tables 2>/dev/null || echo 0)
    total=${total:-0}

    "$exe" >"$LOG_FILE" 2>&1 &
    local pid=$!
    echo "$pid" > "$PID_FILE"
    echo "Starting server (pid $pid), log → server.log" >&2

    if ! wait_until_ready "$total"; then
        if ! is_running "$pid"; then
            echo "Server process exited during startup — check server.log for details." >&2
        else
            echo "Server did not become ready within ${READY_TIMEOUT}s — stopping." >&2
            kill "$pid" 2>/dev/null || true
        fi
        rm -f "$PID_FILE"
        exit 1
    fi

    echo "$BASE_URL"
}

cmd_stop() {
    if [[ ! -f "$PID_FILE" ]]; then
        echo "No PID file found — is the server running?" >&2
        exit 1
    fi

    local pid
    pid=$(<"$PID_FILE")

    if ! is_running "$pid"; then
        echo "Process $pid is not running — removing stale PID file." >&2
        rm -f "$PID_FILE"
        exit 1
    fi

    kill -TERM "$pid"
    echo "Sent SIGTERM to pid $pid, waiting for shutdown…" >&2

    local deadline=$(( $(date +%s) + STOP_TIMEOUT ))
    while (( $(date +%s) < deadline )); do
        is_running "$pid" || break
        sleep 0.1
    done

    if is_running "$pid"; then
        echo "Process did not exit within ${STOP_TIMEOUT}s — sending SIGKILL." >&2
        kill -KILL "$pid" 2>/dev/null || true
    fi

    rm -f "$PID_FILE"
    echo "Server stopped (pid $pid)." >&2
}

# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

case "${1:-}" in
    start) cmd_start ;;
    stop)  cmd_stop  ;;
    *)
        echo "Usage: $(basename "$0") start|stop" >&2
        exit 1
        ;;
esac
