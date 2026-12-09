#!/usr/bin/env bash
# Task Adv 2, the spread of the PP times, second look: what the backends of
# A and B wait for in identical pp-journal runs.
#
#   scripts/taskadv2-waits.sh
#
# RUNS identical runs (pp-journal, WORKERS workers, BATCH units per
# transaction, UNITS units, nothing added to the machine). During each run
# pg_stat_activity of A and of B is sampled every 0.2 s: the active client
# backends by wait event (CPU: running, not waiting). Before each run a
# CHECKPOINT on both servers and a pg_test_fsync probe, as in
# scripts/taskadv2-variance.sh.
#
# -> reports/data/taskadv2-waits.csv: one row per run, server and wait
# event, with `backends` = the mean number of backends in that state over
# the run's samples (rows are appended).
#
# Overridable: RUNS (12), WORKERS (8), BATCH (100), UNITS (1000000), OUT_DIR.
set -uo pipefail

script_dir=$(cd "$(dirname "$0")" && pwd)
if ! command -v pg_ctl >/dev/null && [ -z "${HLS_TRANSFER_REEXEC:-}" ] && command -v direnv >/dev/null; then
    HLS_TRANSFER_REEXEC=1 exec direnv exec "$script_dir/.." "$0" "$@"
fi
export HLS_IO_URING=${HLS_IO_URING:-0}
. "$script_dir/env.sh"
export LC_ALL=C

RUNS=${RUNS:-12}
WORKERS=${WORKERS:-8}
BATCH=${BATCH:-100}
UNITS=${UNITS:-1000000}
OUT_DIR=${OUT_DIR:-$HLS_ROOT/reports/data}
OUT=$OUT_DIR/taskadv2-waits.csv
LOG=$HLS_DATA/taskadv2-waits.log
PG_A_DIR=$HLS_MAIN_ROOT/.pgdata-a
WORK=$HLS_DATA/waits

T=$HLS_BIN/transfer
hls_build_release --product transfer >&2
mkdir -p "$OUT_DIR" "$WORK"
"$script_dir/transfer-db.sh" start a b >&2 && "$script_dir/transfer-db.sh" wait a b >&2 \
    || { echo "the databases do not start" >&2; exit 1; }

sql() { "$script_dir/transfer-db.sh" psql "$1" -Atq -c "$2"; }

fsync_probe() {
    pg_test_fsync -s 1 -f "$PG_A_DIR/fsync-probe" 2>/dev/null \
        | awk '/^[[:space:]]+fdatasync/ { print $(NF - 1); exit }'
    rm -f "$PG_A_DIR/fsync-probe"
}

# sampler server file: one line "wait count" per wait event per sample, a
# line "--" after each sample; runs until killed.
sampler() {
    printf '%s\n' \
        "SELECT coalesce(wait_event_type, 'CPU') || ':' || coalesce(wait_event, '-'), count(*) FROM pg_stat_activity WHERE backend_type = 'client backend' AND state = 'active' AND pid <> pg_backend_pid() GROUP BY 1 UNION ALL SELECT '--', 0;" \
        '\watch i=0.2' \
        | "$script_dir/transfer-db.sh" psql "$1" -At -F ' ' >"$2" 2>/dev/null
}

[ -s "$OUT" ] || echo "run,seconds,fsync_us,server,wait,backends,started_at" >"$OUT"

for run in $(seq "$RUNS"); do
    "$T" reset --target postgres --units "$UNITS" >/dev/null 2>>"$LOG" || { echo "reset failed" >&2; exit 1; }
    sql a CHECKPOINT >/dev/null
    sql b CHECKPOINT >/dev/null
    fsync=$(fsync_probe)
    started=$(date +%FT%T)
    sampler a "$WORK/a.txt" &
    sa=$!
    sampler b "$WORK/b.txt" &
    sb=$!
    row=$("$T" run --target postgres --workers "$WORKERS" --batch "$BATCH" 2>>"$LOG")
    pkill -P "$sa" 2>/dev/null; pkill -P "$sb" 2>/dev/null
    kill "$sa" "$sb" 2>/dev/null
    wait "$sa" "$sb" 2>/dev/null
    seconds=$(cut -d, -f6 <<<"$row")
    "$T" reconcile --target postgres --units "$UNITS" >/dev/null 2>&1 || echo "run $run: reconcile FAILED" >&2
    for server in a b; do
        awk -v run="$run" -v s="$seconds" -v f="$fsync" -v server="$server" -v at="$started" '
            $1 == "--" { samples++; next }
            NF == 2 { n[$1] += $2 }
            END { for (w in n) printf "%s,%s,%s,%s,%s,%.3f,%s\n", run, s, f, server, w, n[w] / samples, at }
        ' "$WORK/$server.txt" | sort -t, -k6 -nr | tee -a "$OUT" | head -n 4 >&2
    done
done
