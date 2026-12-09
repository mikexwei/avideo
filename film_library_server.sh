#!/bin/bash
set -eu

ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"
ADDRESS="127.0.0.1"
BIND_ADDRESS="0.0.0.0"
PORT=8001
DATA_DIR="${FILM_LIBRARY_DATA:-$ROOT/data/film_library}"

server_pid() {
    local pid cwd command
    pid="$(lsof -nP -t -iTCP:"$PORT" -sTCP:LISTEN 2>/dev/null | head -n 1)"
    [ -n "$pid" ] || return 1
    cwd="$(lsof -a -p "$pid" -d cwd -Fn 2>/dev/null | sed -n 's/^n//p')"
    command="$(ps -p "$pid" -o command=)"
    if [ "$cwd" != "$ROOT" ] || [[ "$command" != *" -m flask --app film_library.app run "* ]]; then
        echo "端口 $PORT 已被其他应用占用" >&2
        return 2
    fi
    printf '%s\n' "$pid"
}

start() {
    local pid code
    if pid="$(server_pid)"; then
        echo "片库已在 http://${ADDRESS}:${PORT} 运行(PID ${pid})"
        return
    else
        code=$?
    fi
    [ "$code" -ne 2 ] || return 1
    mkdir -p "$DATA_DIR"
    screen -dmS film-library /bin/sh -c 'exec "$1" -m flask --app film_library.app run --host "$2" --port "$3" >> "$4" 2>&1' \
        film-library "$ROOT/.venv/bin/python" "$BIND_ADDRESS" "$PORT" "$DATA_DIR/server.log"
    for _ in {1..15}; do
        if pid="$(server_pid)" && curl -fsS --max-time 2 "http://${ADDRESS}:${PORT}/about" >/dev/null; then
            echo "片库已启动 http://${ADDRESS}:${PORT} (PID ${pid})"
            return
        fi
        sleep 1
    done
    echo "片库启动失败，请检查 $DATA_DIR/server.log" >&2
    return 1
}

stop() {
    local pid code
    if pid="$(server_pid)"; then
        kill "$pid"
        for _ in {1..10}; do
            if ! kill -0 "$pid" 2>/dev/null; then
                return
            fi
            sleep 1
        done
        echo "片库进程仍在退出" >&2
        return 1
    else
        code=$?
        [ "$code" -ne 2 ]
    fi
}

case "${1:-}" in
    --start) start ;;
    --stop) stop ;;
    --restart) stop && start ;;
    *) echo "用法 $0 {--start | --stop | --restart}" >&2; exit 2 ;;
esac
