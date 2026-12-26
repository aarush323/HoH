#!/usr/bin/env bash
# Early Signal (HoH v2) stack helper.
# Usage: ./run_demo.sh {start|stop|restart|status|logs|clean|help}

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

COMPOSE=(docker compose -f "$SCRIPT_DIR/docker-compose.yml")
API_URL="http://localhost:8000"

log() { printf '[INFO] %s\n' "$*"; }
ok() { printf '[OK]   %s\n' "$*"; }
warn() { printf '[WARN] %s\n' "$*"; }

wait_for_api() {
    log "Waiting for API readiness..."
    for _ in $(seq 1 90); do
        if curl -fsS "$API_URL/api/health" >/dev/null 2>&1; then
            ok "API is responding ($API_URL)"
            return 0
        fi
        sleep 2
    done
    warn "API did not become healthy in time; run './run_demo.sh logs'"
    return 1
}

cmd_start() {
    if ! docker info >/dev/null 2>&1; then
        printf '[ERROR] Docker is not running.\n' >&2
        exit 1
    fi
    log "Starting Early Signal stack (10 services)..."
    "${COMPOSE[@]}" up --build -d
    wait_for_api || true
    ok "Frontend: http://localhost:3000  ·  API docs: $API_URL/api/docs"
}

cmd_stop() {
    log "Stopping stack..."
    "${COMPOSE[@]}" stop
    ok "Stopped"
}

cmd_restart() {
    log "Restarting stack..."
    "${COMPOSE[@]}" restart
    wait_for_api || true
}

cmd_status() {
    "${COMPOSE[@]}" ps
    echo
    curl -fsS "$API_URL/api/ready" || warn "API readiness unavailable"
    echo
}

cmd_logs() {
    "${COMPOSE[@]}" logs --tail=100 -f "${@:-}"
}

cmd_clean() {
    warn "Stopping and removing containers + volumes..."
    "${COMPOSE[@]}" down -v
    ok "Clean complete"
}

cmd_help() {
    cat <<'EOF'
Early Signal (HoH v2) demo helper

Commands:
  start     Build and start all services, wait for API health
  stop      Stop containers
  restart   Restart containers
  status    Show compose service state and /api/ready
  logs      Follow logs (optionally pass service names)
  clean     Stop and remove containers + named volumes
  help      Show this help

Demo accounts (password EarlySignal!123):
  analyst@earlysignal.local   approver@earlysignal.local   admin@earlysignal.local
EOF
}

case "${1:-start}" in
    start) cmd_start ;;
    stop) cmd_stop ;;
    restart) cmd_restart ;;
    status) cmd_status ;;
    logs) shift; cmd_logs "$@" ;;
    clean) cmd_clean ;;
    help|--help|-h) cmd_help ;;
    *) printf '[ERROR] Unknown command: %s\n\n' "$1" >&2; cmd_help; exit 1 ;;
esac
