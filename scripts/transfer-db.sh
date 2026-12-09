#!/usr/bin/env bash
# The databases of Task Adv 2: database A (source, PostgreSQL), database B
# (target: a second PostgreSQL, or the MongoDB replica set of Task 4).
#
#   scripts/transfer-db.sh start [a|b|mongo ...]   start (all three by default);
#                                                  initdb on first use
#   scripts/transfer-db.sh stop [a|b|mongo ...]    clean shutdown
#   scripts/transfer-db.sh kill a|b|mongo ...      SIGKILL: for PostgreSQL the
#                                                  postmaster and every backend
#                                                  at once, for MongoDB all three
#                                                  mongod of the replica set
#   scripts/transfer-db.sh pause a|b ...           SIGSTOP to the postmaster and
#                                                  every backend: the server
#                                                  keeps its connections but
#                                                  answers nothing (a stalled
#                                                  machine); MongoDB nodes:
#                                                  scripts/mongo.sh pause-node
#   scripts/transfer-db.sh resume a|b ...          SIGCONT to the same processes
#   scripts/transfer-db.sh wait a|b|mongo ...      wait until it accepts work
#                                                  (MongoDB: has a PRIMARY)
#   scripts/transfer-db.sh status                  which of them run
#   scripts/transfer-db.sh psql a|b [args]         psql into database A or B
#
# PostgreSQL A: data in .pgdata-a, 127.0.0.1:$TRANSFER_PG_A_PORT (21470);
# PostgreSQL B: .pgdata-b, $TRANSFER_PG_B_PORT (21471). Both with fsync and
# synchronous_commit on (the defaults), trust auth for user postgres,
# max_prepared_transactions 300 (two-phase commit) and max_connections 400.
# Server logs: .pgdata-{a,b}/server.log. MongoDB: scripts/mongo.sh (ports
# 21430-21432), with its node logs in .data/mongo-logs so the Task 4 logs in
# reports/logs stay as they are.
set -euo pipefail

script_dir=$(cd "$(dirname "$0")" && pwd)
if ! command -v pg_ctl >/dev/null && [ -z "${HLS_TRANSFER_REEXEC:-}" ] && command -v direnv >/dev/null; then
    HLS_TRANSFER_REEXEC=1 exec direnv exec "$script_dir/.." "$0" "$@"
fi
. "$script_dir/env.sh"

export MONGO_LOG_DIR=$HLS_ROOT/.data/mongo-logs
mkdir -p "$MONGO_LOG_DIR"

pg_dir() { printf '%s/.pgdata-%s\n' "$HLS_MAIN_ROOT" "$1"; }
pg_port() {
    case $1 in
        a) printf '%s\n' "$TRANSFER_PG_A_PORT" ;;
        b) printf '%s\n' "$TRANSFER_PG_B_PORT" ;;
    esac
}

pg_running() { pg_ctl -D "$(pg_dir "$1")" status >/dev/null 2>&1; }

pg_start() {
    local name=$1 dir port output
    dir=$(pg_dir "$name")
    port=$(pg_port "$name")
    if [ ! -f "$dir/PG_VERSION" ]; then
        output=$(initdb -D "$dir" -U postgres --auth=trust --encoding=UTF8 --locale=C 2>&1) \
            || { printf '%s\n' "$output" >&2; return 1; }
    fi
    if pg_running "$name"; then
        echo "postgres $name already running" >&2
        return
    fi
    pg_ctl -D "$dir" -l "$dir/server.log" -w -t 120 \
        -o "-p $port -c listen_addresses=127.0.0.1 -c unix_socket_directories='$dir' -c max_prepared_transactions=300 -c max_connections=400" \
        start >/dev/null || { tail -n 20 "$dir/server.log" >&2; return 1; }
    echo "postgres $name started on 127.0.0.1:$port" >&2
}

pg_stop() {
    local dir
    dir=$(pg_dir "$1")
    if pg_running "$1"; then
        pg_ctl -D "$dir" -m fast -w stop >/dev/null
        echo "postgres $1 stopped" >&2
    fi
}

# SIGKILL to the postmaster and all its children at once: what a crash of
# the machine does to the server, so the next start runs crash recovery.
pg_kill() {
    local dir pid children
    dir=$(pg_dir "$1")
    [ -f "$dir/postmaster.pid" ] || { echo "postgres $1 is not running" >&2; return; }
    pid=$(head -n 1 "$dir/postmaster.pid")
    children=$(pgrep -P "$pid" || true)
    # shellcheck disable=SC2086 # the children are separate pids
    kill -9 "$pid" $children 2>/dev/null || true
    while kill -0 "$pid" 2>/dev/null; do sleep 0.05; done
    echo "postgres $1 killed (postmaster $pid and $(wc -w <<<"$children") backends)" >&2
}

# SIGSTOP / SIGCONT to the postmaster and all its children. The children
# are read again on resume: a paused postmaster forks none.
pg_signal() {
    local dir pid children
    dir=$(pg_dir "$1")
    [ -f "$dir/postmaster.pid" ] || { echo "postgres $1 is not running" >&2; return 1; }
    pid=$(head -n 1 "$dir/postmaster.pid")
    children=$(pgrep -P "$pid" || true)
    # shellcheck disable=SC2086 # the children are separate pids
    kill -s "$2" "$pid" $children 2>/dev/null || true
    echo "postgres $1 $( [ "$2" = STOP ] && echo paused || echo resumed) (postmaster $pid and $(wc -w <<<"$children") backends)" >&2
}
pg_pause() { pg_signal "$1" STOP; }
pg_resume() { pg_signal "$1" CONT; }

pg_wait() {
    local dir port deadline=$((SECONDS + 120))
    dir=$(pg_dir "$1")
    port=$(pg_port "$1")
    until psql -X -q -h "$dir" -p "$port" -U postgres -d postgres -c 'SELECT 1' >/dev/null 2>&1; do
        [ "$SECONDS" -lt "$deadline" ] || { echo "postgres $1 does not accept connections" >&2; return 1; }
        sleep 0.2
    done
}

mongo_kill() {
    local n
    for n in 1 2 3; do
        "$script_dir/mongo.sh" kill-node "$n" >&2 || true
    done
}

each() {
    local action=$1 part parts
    shift
    parts=("$@")
    [ ${#parts[@]} -gt 0 ] || parts=(a b mongo)
    for part in "${parts[@]}"; do
        case $part in
            a | b) "pg_$action" "$part" ;;
            mongo)
                case $action in
                    start) "$script_dir/mongo.sh" start >&2 ;;
                    stop) "$script_dir/mongo.sh" stop >&2 ;;
                    kill) mongo_kill ;;
                    wait) "$script_dir/mongo.sh" wait-primary >&2 ;;
                esac
                ;;
            *) echo "unknown database: $part (a, b or mongo)" >&2; exit 2 ;;
        esac
    done
}

case "${1:-}" in
    start | stop | wait) action=$1; shift; each "$action" ${@:+"$@"} ;;
    pause | resume)
        action=$1
        shift
        for part in "$@"; do
            case $part in
                a | b) "pg_$action" "$part" ;;
                *) echo "$action what? a or b (MongoDB: scripts/mongo.sh $action-node N)" >&2; exit 2 ;;
            esac
        done
        ;;
    kill)
        shift
        [ $# -gt 0 ] || { echo "kill what? a, b or mongo" >&2; exit 2; }
        each kill "$@"
        ;;
    status)
        for name in a b; do
            if pg_running "$name"; then echo "postgres $name: running"; else echo "postgres $name: stopped"; fi
        done
        "$script_dir/mongo.sh" status 2>/dev/null | head -n 4 || echo "mongo: stopped"
        ;;
    psql)
        name=${2:?a or b}
        shift 2
        exec psql -X -h "$(pg_dir "$name")" -p "$(pg_port "$name")" -U postgres -d postgres "$@"
        ;;
    *)
        echo "usage: $0 start|stop [a|b|mongo ...] | kill a|b|mongo ... | pause|resume a|b ... | wait a|b|mongo ... | status | psql a|b [args]" >&2
        exit 2
        ;;
esac
