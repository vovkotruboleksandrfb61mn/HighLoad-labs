#!/usr/bin/env bash
# Task Adv 2, the spread of the PP times: why one pp-journal run of 1 000 000
# units takes 31 s and the next 75 s with the same settings.
#
#   scripts/taskadv2-variance.sh
#
# ROUNDS rounds; in each, every DESIGN runs once under every CONDITION, in a
# shuffled order (seeded by the round number):
#
#   base     nothing added
#   cpu      CPU_HOGS busy loops (one per core by default) on the same machine
#   io       IO_READERS loops reading a 4 GiB file with O_DIRECT from the disk
#            the databases live on (what a backup or a copy running next to
#            the databases does to them)
#   flush    FLUSHERS loops writing 4 kB blocks with O_DSYNC to a file on
#            the database disk (another program that commits to the same
#            disk: every write waits for a cache flush of the SSD, like a
#            commit)
#   bigwal   max_wal_size 16GB and checkpoint_timeout 30min on both servers
#            for the run (ALTER SYSTEM + reload), so no checkpoint falls into it
#
# Before each run: CHECKPOINT on both servers (every run starts without
# checkpoint debt) and a pg_test_fsync probe on the database disk (fdatasync
# of one 8 kB write, microseconds: how long a commit waits for the disk at that moment). Around
# each run the script reads the counters of the machine and of the servers:
# disk traffic of the database disk, IO and CPU pressure (PSI), CPU busy,
# pages swapped in and out, checkpoints and WAL bytes of A and B.
#
# -> reports/data/taskadv2-variance.csv (rows are appended)
#
# A file .data/variance.pause holds the script before its next run (to build
# something without disturbing a measurement); remove it to go on.
#
# Overridable: ROUNDS (10), DESIGNS ("pp-journal pp-2pc"), CONDITIONS
# ("base cpu io bigwal"), WORKERS (8), BATCH (100), UNITS (1000000),
# CPU_HOGS (nproc), IO_READERS (2), FLUSHERS (1), FIRST_ROUND (1: the number
# of the first round, to append rounds to an earlier batch), DISK (the device of the database
# directory, e.g. nvme0n1), OUT_DIR.
set -uo pipefail

script_dir=$(cd "$(dirname "$0")" && pwd)
if ! command -v pg_ctl >/dev/null && [ -z "${HLS_TRANSFER_REEXEC:-}" ] && command -v direnv >/dev/null; then
    HLS_TRANSFER_REEXEC=1 exec direnv exec "$script_dir/.." "$0" "$@"
fi
export HLS_IO_URING=${HLS_IO_URING:-0}
. "$script_dir/env.sh"

ROUNDS=${ROUNDS:-10}
DESIGNS=${DESIGNS:-"pp-journal pp-2pc"}
CONDITIONS=${CONDITIONS:-"base cpu io bigwal"}
WORKERS=${WORKERS:-8}
BATCH=${BATCH:-100}
UNITS=${UNITS:-1000000}
CPU_HOGS=${CPU_HOGS:-$(nproc)}
IO_READERS=${IO_READERS:-2}
FLUSHERS=${FLUSHERS:-1}
FIRST_ROUND=${FIRST_ROUND:-1}
OUT_DIR=${OUT_DIR:-$HLS_ROOT/reports/data}
OUT=$OUT_DIR/taskadv2-variance.csv
LOG=$HLS_DATA/taskadv2-variance.log
PAUSE=$HLS_DATA/variance.pause
PG_A_DIR=$HLS_MAIN_ROOT/.pgdata-a
if [ -z "${DISK:-}" ]; then
    # The whole device under the partition that holds the database directory.
    part=$(df --output=source "$PG_A_DIR" | tail -n 1)
    DISK=$(lsblk -no PKNAME "$part" 2>/dev/null | head -n 1)
    DISK=${DISK:-$(basename "$part" | sed -E "s/(nvme[0-9]+n[0-9]+)p[0-9]+$/\1/; s/^(sd[a-z]+)[0-9]+$/\1/")}
fi

T=$HLS_BIN/transfer
hls_build_release --product transfer >&2
mkdir -p "$OUT_DIR" "$HLS_DATA"
"$script_dir/transfer-db.sh" start a b >&2 && "$script_dir/transfer-db.sh" wait a b >&2 \
    || { echo "the databases do not start" >&2; exit 1; }

sql() { "$script_dir/transfer-db.sh" psql "$1" -Atq -c "$2"; }

design_args() {
    case $1 in
        pp-journal) echo "--target postgres" ;;
        pp-2pc) echo "--target postgres --design twophase" ;;
        *) echo "unknown design: $1" >&2; return 1 ;;
    esac
}

# The counters, as one line of numbers:
# disk sectors read, written; IO some, full (us); CPU some (us);
# CPU busy, total (jiffies); pages swapped in, out;
# checkpoints A, B; WAL bytes A, B.
counters() {
    local disk psi_io psi_cpu cpu swap db
    disk=$(awk -v d="$DISK" '$3 == d { print $6, $10 }' /proc/diskstats)
    psi_io=$(awk '{ split($5, t, "="); printf "%s ", t[2] }' /proc/pressure/io)
    psi_cpu=$(awk '$1 == "some" { split($5, t, "="); print t[2] }' /proc/pressure/cpu)
    cpu=$(awk '$1 == "cpu" { total = 0; for (i = 2; i <= 9; i++) total += $i; print total - $5 - $6, total }' /proc/stat)
    swap=$(awk '$1 == "pswpin" { i = $2 } $1 == "pswpout" { o = $2 } END { print i, o }' /proc/vmstat)
    db="$(sql a 'SELECT num_timed + num_requested FROM pg_stat_checkpointer') $(sql b 'SELECT num_timed + num_requested FROM pg_stat_checkpointer')"
    db="$db $(sql a 'SELECT wal_bytes FROM pg_stat_wal') $(sql b 'SELECT wal_bytes FROM pg_stat_wal')"
    echo "$disk $psi_io $psi_cpu $cpu $swap $db"
}

# fdatasync of one 8 kB write on the database disk, microseconds.
fsync_probe() {
    pg_test_fsync -s 1 -f "$PG_A_DIR/fsync-probe" 2>/dev/null \
        | awk '/^[[:space:]]+fdatasync/ { print $(NF - 1); exit }'
    rm -f "$PG_A_DIR/fsync-probe"
}

hogs=()
start_load() {
    case $1 in
        cpu)
            for _ in $(seq "$CPU_HOGS"); do
                bash -c 'while :; do :; done' &
                hogs+=($!)
            done
            ;;
        io)
            local file=$HLS_DATA/variance-read.bin
            [ -f "$file" ] && [ "$(stat -c %s "$file")" -ge 4294967296 ] \
                || dd if=/dev/urandom of="$file" bs=1M count=4096 status=none
            for _ in $(seq "$IO_READERS"); do
                bash -c "while :; do dd if='$file' of=/dev/null bs=1M iflag=direct status=none; done" &
                hogs+=($!)
            done
            ;;
        flush)
            for i in $(seq "$FLUSHERS"); do
                bash -c "while :; do dd if=/dev/zero of='$HLS_DATA/variance-flush-$i.bin' bs=4k count=2560 oflag=dsync status=none; done" &
                hogs+=($!)
            done
            ;;
        bigwal)
            for d in a b; do
                sql "$d" "ALTER SYSTEM SET max_wal_size = '16GB'" >/dev/null
                sql "$d" "ALTER SYSTEM SET checkpoint_timeout = '30min'" >/dev/null
                sql "$d" 'SELECT pg_reload_conf()' >/dev/null
            done
            ;;
    esac
}

stop_load() {
    local pid
    for pid in "${hogs[@]}"; do
        pkill -P "$pid" 2>/dev/null
        kill "$pid" 2>/dev/null
    done
    wait 2>/dev/null
    hogs=()
    if [ "$1" = bigwal ]; then
        for d in a b; do
            sql "$d" 'ALTER SYSTEM RESET max_wal_size' >/dev/null
            sql "$d" 'ALTER SYSTEM RESET checkpoint_timeout' >/dev/null
            sql "$d" 'SELECT pg_reload_conf()' >/dev/null
        done
    fi
}
trap 'stop_load none; exit 130' INT TERM

# The derived columns from the counters before ($1) and after ($2) a run of $3 s.
derive() {
    awk -v s="$3" -v before="$1" -v after="$2" 'BEGIN {
        n = split(before, b, " "); split(after, a, " ")
        for (i = 1; i <= n; i++) d[i] = a[i] - b[i]
        us = s * 1e6
        printf "%.1f,%.1f,%.1f,%.1f,%.1f,%.1f,%d,%d,%d,%d,%.0f,%.0f",
            d[1] * 512 / 1e6 / s, d[2] * 512 / 1e6 / s,
            100 * d[3] / us, 100 * d[4] / us, 100 * d[5] / us,
            100 * d[6] / d[7], d[8], d[9], d[10], d[11],
            d[12] / 1e6, d[13] / 1e6
    }'
}

[ -s "$OUT" ] || echo "round,condition,design,workers,batch,seconds,units_per_sec,reconciled,fsync_us,disk_read_mbs,disk_write_mbs,io_some_pct,io_full_pct,cpu_some_pct,cpu_busy_pct,swap_in_pages,swap_out_pages,checkpoints_a,checkpoints_b,wal_mb_a,wal_mb_b,started_at" >"$OUT"
echo "database disk: $DISK" >&2

for round in $(seq "$FIRST_ROUND" $((FIRST_ROUND + ROUNDS - 1))); do
    runs=$(for c in $CONDITIONS; do for d in $DESIGNS; do echo "$c $d"; done; done \
        | shuf --random-source=<(yes "$round"))
    while read -r condition design; do
        while [ -e "$PAUSE" ]; do sleep 5; done
        # shellcheck disable=SC2046 # the options are separate words
        "$T" reset $(design_args "$design" | sed 's/ --design twophase//') --units "$UNITS" >/dev/null 2>>"$LOG" \
            || { echo "transfer reset failed" >&2; exit 1; }
        sql a CHECKPOINT >/dev/null
        sql b CHECKPOINT >/dev/null
        start_load "$condition"
        sleep 2
        fsync=$(fsync_probe)
        started=$(date +%FT%T)
        before=$(counters)
        t0=$(date +%s.%N)
        # shellcheck disable=SC2046
        row=$("$T" run $(design_args "$design") --workers "$WORKERS" --batch "$BATCH" 2>>"$LOG")
        t1=$(date +%s.%N)
        after=$(counters)
        stop_load "$condition"
        # shellcheck disable=SC2046
        check=$("$T" reconcile $(design_args "$design" | sed 's/ --design twophase//') --units "$UNITS" 2>/dev/null)
        seconds=$(cut -d, -f6 <<<"$row")
        rate=$(cut -d, -f7 <<<"$row")
        wall=$(awk -v a="$t0" -v b="$t1" 'BEGIN { print b - a }')
        echo "$round,$condition,$design,$WORKERS,$BATCH,$seconds,$rate,${check##*,},$fsync,$(derive "$before" "$after" "$wall"),$started" \
            | tee -a "$OUT" >&2
    done <<<"$runs"
done
