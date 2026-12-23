#!/usr/bin/env bash
# PayGuard End-to-End Defense Command Center — Unified Launcher
# Resolves paths portably, installs missing dependencies if needed,
# launches FastAPI (:8000) + Vite (:5173), and cleans up gracefully on Ctrl+C.

set -euo pipefail

WEBAPP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$WEBAPP_DIR/.." && pwd)"
BACKEND_DIR="$WEBAPP_DIR/backend"
FRONTEND_DIR="$WEBAPP_DIR/frontend"

BACKEND_PORT="${BACKEND_PORT:-8000}"
FRONTEND_PORT="${FRONTEND_PORT:-5173}"

BACKEND_PID=""
FRONTEND_PID=""
CLEANED_UP=0

cleanup() {
  if [[ "$CLEANED_UP" -eq 1 ]]; then
    return
  fi
  CLEANED_UP=1
  echo ""
  echo "[PayGuard] Shutting down Defense Command Center..."

  # Stop any active Phase 4B streaming processes & release Spark worker cores
  curl -s -m 3 -X POST "http://127.0.0.1:${BACKEND_PORT}/api/phase4b/stop" >/dev/null 2>&1 || true
  docker exec payguard-jupyter pkill -f stream_fraud_detector.py >/dev/null 2>&1 || true

  if [[ -n "$FRONTEND_PID" ]] && kill -0 "$FRONTEND_PID" 2>/dev/null; then
    kill -TERM "$FRONTEND_PID" 2>/dev/null || true
    wait "$FRONTEND_PID" 2>/dev/null || true
  fi

  if [[ -n "$BACKEND_PID" ]] && kill -0 "$BACKEND_PID" 2>/dev/null; then
    kill -TERM "$BACKEND_PID" 2>/dev/null || true
    wait "$BACKEND_PID" 2>/dev/null || true
  fi

  echo "[PayGuard] Clean shutdown complete."
}

trap cleanup SIGINT SIGTERM EXIT

echo "=================================================================="
echo "  PayGuard End-to-End Defense Command Center"
echo "  Repository Root : $REPO_ROOT"
echo "=================================================================="

# 1. Resolve or create Python virtual environment & verify backend dependencies
if [[ -x "$REPO_ROOT/.venv/bin/python" ]]; then
  PY_BIN="$REPO_ROOT/.venv/bin/python"
elif [[ -x "$WEBAPP_DIR/.venv/bin/python" ]]; then
  PY_BIN="$WEBAPP_DIR/.venv/bin/python"
else
  echo "[setup] Creating Python virtual environment at $REPO_ROOT/.venv ..."
  python3 -m venv "$REPO_ROOT/.venv"
  PY_BIN="$REPO_ROOT/.venv/bin/python"
fi

if ! "$PY_BIN" -c "import fastapi, uvicorn, websockets, kafka" >/dev/null 2>&1; then
  echo "[setup] Installing missing Python backend packages into $(dirname "$PY_BIN") ..."
  "$PY_BIN" -m pip install --upgrade pip -q
  "$PY_BIN" -m pip install -r "$BACKEND_DIR/requirements.txt"
fi
echo "[ready] Python runtime : $PY_BIN"

# 2. Verify Node/Vite frontend dependencies
if [[ ! -d "$FRONTEND_DIR/node_modules" ]]; then
  echo "[setup] Installing frontend npm packages in $FRONTEND_DIR ..."
  (cd "$FRONTEND_DIR" && npm install)
fi
echo "[ready] Frontend deps  : $FRONTEND_DIR/node_modules"

export NO_PROXY="localhost,127.0.0.1,::1,${NO_PROXY:-}"
export no_proxy="localhost,127.0.0.1,::1,${no_proxy:-}"

# 3. Start FastAPI Backend (:8000)
echo "[start] Launching FastAPI Backend on http://localhost:${BACKEND_PORT} ..."
(
  cd "$BACKEND_DIR"
  exec "$PY_BIN" -m uvicorn main:app --host 0.0.0.0 --port "$BACKEND_PORT" --log-level info
) &
BACKEND_PID=$!

for _ in {1..30}; do
  if curl -sf "http://127.0.0.1:${BACKEND_PORT}/api/health" >/dev/null 2>&1; then
    break
  fi
  if ! kill -0 "$BACKEND_PID" 2>/dev/null; then
    echo "[error] FastAPI backend exited prematurely." >&2
    exit 1
  fi
  sleep 0.5
done

# 4. Start React + Vite Frontend (:5173)
echo "[start] Launching React + Vite SOC UI on http://localhost:${FRONTEND_PORT} ..."
(
  cd "$FRONTEND_DIR"
  exec env -u HTTP_PROXY -u HTTPS_PROXY -u http_proxy -u https_proxy npm run dev -- --port "$FRONTEND_PORT"
) &
FRONTEND_PID=$!

for _ in {1..30}; do
  if curl -sf "http://127.0.0.1:${FRONTEND_PORT}" >/dev/null 2>&1; then
    break
  fi
  if ! kill -0 "$FRONTEND_PID" 2>/dev/null; then
    echo "[error] Vite frontend exited prematurely." >&2
    exit 1
  fi
  sleep 0.5
done

echo ""
echo "=================================================================="
echo "  PayGuard Command Center is LIVE:"
echo "    -> Defense Dashboard : http://localhost:${FRONTEND_PORT}"
echo "    -> Backend API Docs  : http://localhost:${BACKEND_PORT}/docs"
echo "  Press Ctrl+C to stop both servers and clean up streaming jobs."
echo "=================================================================="

wait -n "$BACKEND_PID" "$FRONTEND_PID"
