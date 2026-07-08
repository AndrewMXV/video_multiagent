#!/usr/bin/env bash
# Run the whole local pipeline stack: outbox relay + workflow engine + all 7 workers.
#
#   scripts/run-local.sh start    # launch everything in the background (logs in .local-run/)
#   scripts/run-local.sh status   # show which processes are alive
#   scripts/run-local.sh stop     # stop ONLY the processes this script started
#
# Provider selection is plain env config (see README "Real run"): e.g.
#   export APP_PROFILE=local
#   export VPIPE_VIDEO__PROVIDER=ffmpeg
#   export VPIPE_STT__PROVIDER=whisper_local
#   export VPIPE_LLM__PROVIDER=openai VPIPE_LLM__OPENAI_BASE_URL=... etc.
#
# This script manages ONLY its own child processes (PIDs it wrote itself);
# it never touches anything else running on the machine.
set -euo pipefail

cd "$(dirname "$0")/.."
RUN_DIR=".local-run"
PID_FILE="$RUN_DIR/pids"
VPIPE="${VPIPE_BIN:-.venv/bin/vpipe}"

start() {
    mkdir -p "$RUN_DIR/logs"
    if [[ -f "$PID_FILE" ]]; then
        # self-heal from a fully-dead stack (e.g. the process crashed): only a
        # LIVE pid blocks a new start; a stale file is cleaned automatically.
        local any_alive=0
        while read -r pid _name; do
            kill -0 "$pid" 2>/dev/null && any_alive=1
        done < "$PID_FILE"
        if [[ "$any_alive" == "1" ]]; then
            echo "stack already running — run 'stop' first"; exit 1
        fi
        echo "stale pid file (all processes dead) — cleaning up"
        rm -f "$PID_FILE"
    fi
    : > "$PID_FILE"
    # ONE process for the whole stack: the local profile's event bus is
    # in-memory, so relay/engine/workers must share a process (vpipe run-all).
    # The docker profile (Redis Streams bus) is the multi-process path.
    echo "starting vpipe run-all (relay + engine + all workers, APP_PROFILE=${APP_PROFILE:-local})"
    "$VPIPE" run-all > "$RUN_DIR/logs/run-all.log" 2>&1 & echo "$! run-all" >> "$PID_FILE"
    sleep 1
    status
    echo "log: $RUN_DIR/logs/run-all.log"
}

status() {
    [[ -f "$PID_FILE" ]] || { echo "not running (no $PID_FILE)"; return; }
    while read -r pid name; do
        if kill -0 "$pid" 2>/dev/null; then echo "  up   $name ($pid)"; else echo "  DOWN $name ($pid)"; fi
    done < "$PID_FILE"
}

stop() {
    [[ -f "$PID_FILE" ]] || { echo "nothing to stop (no $PID_FILE)"; return; }
    while read -r pid name; do
        if kill -0 "$pid" 2>/dev/null; then kill "$pid" && echo "  stopped $name ($pid)"; fi
    done < "$PID_FILE"
    rm -f "$PID_FILE"
}

case "${1:-}" in
    start)  start ;;
    status) status ;;
    stop)   stop ;;
    *) echo "usage: $0 start|status|stop"; exit 1 ;;
esac
