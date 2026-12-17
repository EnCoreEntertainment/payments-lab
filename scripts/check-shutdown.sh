#!/usr/bin/env bash
# scripts/check-shutdown.sh - reproducible F-15 check: SIGTERM stops API and
# worker within 10 seconds with exit code 0 and a "graceful shutdown complete"
# log line. Recreates the compose stack from scratch and cleans up afterwards.
set -Eeuo pipefail

cd "$(dirname "$0")/.."

export API_PORT="${API_PORT:-8080}"
export POSTGRES_PORT="${POSTGRES_PORT:-5432}"
export REDIS_PORT="${REDIS_PORT:-6379}"
export RABBITMQ_PORT="${RABBITMQ_PORT:-5672}"
export RABBITMQ_MANAGEMENT_PORT="${RABBITMQ_MANAGEMENT_PORT:-15672}"
export MOCK_WEBHOOK_PORT="${MOCK_WEBHOOK_PORT:-9000}"
export WORKER_METRICS_PORT="${WORKER_METRICS_PORT:-9091}"

cleanup() {
  docker compose down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "==> starting stack"
docker compose down -v --remove-orphans >/dev/null 2>&1 || true
docker compose up -d --build >/dev/null

for svc in api worker; do
  cid=$(docker compose ps -q "$svc")
  deadline=$((SECONDS + 120))
  while :; do
    status=$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$cid" 2>/dev/null || echo missing)
    if [ "$status" = "healthy" ]; then
      break
    fi
    if [ "$SECONDS" -ge "$deadline" ]; then
      echo "FAIL: timed out waiting for $svc to become healthy (last status: $status)" >&2
      docker compose logs "$svc" >&2 || true
      exit 1
    fi
    sleep 1
  done
done

check_service() {
  local svc="$1"
  local cid start_ns elapsed_ms exit_code running
  cid=$(docker compose ps -q "$svc")
  start_ns=$(date +%s%N)
  docker kill -s TERM "$cid" >/dev/null

  while :; do
    running=$(docker inspect -f '{{.State.Running}}' "$cid" 2>/dev/null || echo false)
    [ "$running" = "false" ] && break
    elapsed_ms=$(( ($(date +%s%N) - start_ns) / 1000000 ))
    if [ "$elapsed_ms" -gt 10000 ]; then
      echo "FAIL: $svc did not exit within 10s" >&2
      docker logs "$cid" >&2 || true
      exit 1
    fi
    sleep 0.1
  done

  elapsed_ms=$(( ($(date +%s%N) - start_ns) / 1000000 ))
  exit_code=$(docker inspect -f '{{.State.ExitCode}}' "$cid")
  if [ "$exit_code" != "0" ]; then
    echo "FAIL: $svc exited with code $exit_code after ${elapsed_ms}ms" >&2
    docker logs "$cid" >&2 || true
    exit 1
  fi
  if ! docker logs "$cid" 2>&1 | grep -q 'graceful shutdown complete'; then
    echo "FAIL: $svc log does not contain 'graceful shutdown complete'" >&2
    docker logs "$cid" >&2 || true
    exit 1
  fi
  if [ "$elapsed_ms" -gt 10000 ]; then
    echo "FAIL: $svc shutdown took ${elapsed_ms}ms (> 10s)" >&2
    exit 1
  fi
  echo "PASS: $svc exited in ${elapsed_ms}ms (exit=$exit_code, graceful shutdown complete)"
}

check_service api
check_service worker

echo "F-15 graceful shutdown check passed"
