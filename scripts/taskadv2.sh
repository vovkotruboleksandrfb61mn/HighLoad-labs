#!/usr/bin/env bash
# Task Adv 2 measurements: moving units from A (PostgreSQL) to B (PostgreSQL
# or MongoDB) with the transfer service.
#
#   scripts/taskadv2.sh [part ...]     (sweep-slow sweep-fast kills by default)
#
# Designs (transfer run options):
#   pp-journal   --target postgres                   journal + idempotent credit
#   pp-2pc       --target postgres --design twophase two-phase commit
#   pm-txn       --target mongo --mongo-mode transaction
#                                                    journal; credit = MongoDB
#                                                    transaction on a balance document
#   pm-ledger    --target mongo --mongo-mode ledger  journal; credit = one document
#                                                    per transfer, B = their count
#
# sweep-slow   experiment 1 for the one-unit designs (--batch 1) on
#              SLOW_UNITS (100 000) units: N = 1, 2, 4, ... up to MIN_WORKERS
#              and on while the time still improves (by at least 2 %), once each
#              -> reports/data/taskadv2-sweep.csv
# sweep-fast   the same with --batch FAST_BATCH (100) on 1 000 000 units,
#              REPEATS times -> the same CSV
# kills        experiments 2-4 with --batch FAST_BATCH on 1 000 000 units at
#              the best N of each design (median time of sweep-fast): when A
#              reaches about KILL_AT (500 000), SIGKILL the service (read A
#              and B while it is down, start it again), database A or database
#              B (PostgreSQL B, or all three mongod), which is started again
#              DOWN_FOR s later; the service is not restarted for a database
#              kill. REPEATS times. -> reports/data/taskadv2-kills.csv, and
#              A, B, A + B every 0.2 s -> reports/data/taskadv2-timeline/
# Every run starts from transfer reset (A = UNITS, B = 0) and ends with
# transfer reconcile.
#
# Needs scripts/transfer-db.sh start (both PostgreSQL servers and MongoDB).
# Overridable: SLOW_UNITS, UNITS (1000000), FAST_BATCH (100), REPEATS (3),
# DESIGNS (all four), KILL_WHAT ("service a b"), FIRST_REPEAT (1, for the kills:
# to add or redo repeats; rows are appended), MIN_WORKERS (16: the sweep always goes at least this
# far, then on while the time improves), START_WORKERS (1), MAX_WORKERS
# (256), KILL_AT, DOWN_FOR (5), OUT_DIR.
set -uo pipefail

script_dir=$(cd "$(dirname "$0")" && pwd)
if ! command -v pg_ctl >/dev/null && [ -z "${HLS_TRANSFER_REEXEC:-}" ] && command -v direnv >/dev/null; then
    HLS_TRANSFER_REEXEC=1 exec direnv exec "$script_dir/.." "$0" "$@"
fi
export HLS_IO_URING=${HLS_IO_URING:-0}
. "$script_dir/env.sh"

SLOW_UNITS=${SLOW_UNITS:-100000}
UNITS=${UNITS:-1000000}
FAST_BATCH=${FAST_BATCH:-100}
REPEATS=${REPEATS:-3}
DESIGNS=${DESIGNS:-"pp-journal pp-2pc pm-txn pm-ledger"}
MIN_WORKERS=${MIN_WORKERS:-16}
START_WORKERS=${START_WORKERS:-1}
MAX_WORKERS=${MAX_WORKERS:-256}
KILL_AT=${KILL_AT:-$((UNITS / 2))}
DOWN_FOR=${DOWN_FOR:-5}
OUT_DIR=${OUT_DIR:-$HLS_ROOT/reports/data}
SWEEP=$OUT_DIR/taskadv2-sweep.csv
KILLS=$OUT_DIR/taskadv2-kills.csv
TIMELINES=$OUT_DIR/taskadv2-timeline
parts=${*:-sweep-slow sweep-fast kills}

T=$HLS_BIN/transfer
hls_build_release --product transfer >&2
mkdir -p "$OUT_DIR" "$TIMELINES" "$HLS_DATA"
# The databases must be up: a run against a database that is not there
# would only retry for ever. Starting one that runs is a no-op.
"$script_dir/transfer-db.sh" start >&2 && "$script_dir/transfer-db.sh" wait a b mongo >&2 \
    || { echo "the databases do not start" >&2; exit 1; }

# reset design units: A = units, B = 0; stops the script if it fails.
reset_or_die() {
    # shellcheck disable=SC2046 # the options are separate words
    "$T" reset $(db_args "$1") --units "$2" >/dev/null 2>>"$HLS_DATA/taskadv2-run.log" \
        || { echo "transfer reset failed for $1; is every database up?" >&2; exit 1; }
}

design_args() {
    case $1 in
        pp-journal) echo "--target postgres" ;;
        pp-2pc) echo "--target postgres --design twophase" ;;
        pm-txn) echo "--target mongo --mongo-mode transaction" ;;
        pm-ledger) echo "--target mongo --mongo-mode ledger" ;;
        *) echo "unknown design: $1" >&2; return 1 ;;
    esac
}

# Database options only (reset, status, reconcile, watch take no --design).
db_args() { design_args "$1" | sed 's/ --design twophase//'; }

# run_once design scale batch workers label -> prints "run CSV row|reconcile row"
run_once() {
    local design=$1 units=$2 batch=$3 workers=$4 label=$5 row check
    reset_or_die "$design" "$units"
    row=$("$T" run $(design_args "$design") --workers "$workers" --batch "$batch" --label "$label" 2>>"$HLS_DATA/taskadv2-run.log")
    check=$("$T" reconcile $(db_args "$design") --units "$units" 2>/dev/null)
    echo "$row|${check##*,}"
}

sweep_header() {
    [ -s "$SWEEP" ] || echo "scale,repeat,label,variant,design,workers,batch,seconds,units_per_sec,units,recovered,errors,conflicts,reconciled" >"$SWEEP"
}

# sweep scale-name units batch repeat design
sweep() {
    local name=$1 units=$2 batch=$3 repeat=$4 design=$5 workers=$START_WORKERS best="" result seconds
    while [ "$workers" -le "$MAX_WORKERS" ]; do
        result=$(run_once "$design" "$units" "$batch" "$workers" "$design") || exit 1
        echo "$name,$repeat,${result%|*},${result##*|}" | tee -a "$SWEEP" >&2
        seconds=$(cut -d, -f6 <<<"${result%|*}")
        if [ "$workers" -ge "$MIN_WORKERS" ] && [ -n "$best" ] && ! awk -v s="$seconds" -v b="$best" 'BEGIN { exit !(s < b * 0.98) }'; then
            break
        fi
        if [ -z "$best" ] || awk -v s="$seconds" -v b="$best" 'BEGIN { exit !(s < b) }'; then
            best=$seconds
        fi
        workers=$((workers * 2))
    done
}

# The N with the smallest median time of sweep-fast for a design.
best_workers() {
    awk -F, -v d="$1" '$1 == "fast" && $3 == d { t[$6] = t[$6] " " $8 }
        END {
            for (n in t) {
                k = split(t[n], v, " "); asort(v)
                m = (k % 2) ? v[(k + 1) / 2] : (v[k / 2] + v[k / 2 + 1]) / 2
                if (best == "" || m < bm) { best = n; bm = m }
            }
            print best
        }' "$SWEEP"
}

kill_target() {
    case $1 in
        a) "$script_dir/transfer-db.sh" kill a ;;
        b) "$script_dir/transfer-db.sh" kill "$( [[ $2 == pm-* ]] && echo mongo || echo b )" ;;
    esac
}

start_target() {
    case $1 in
        a) "$script_dir/transfer-db.sh" start a && "$script_dir/transfer-db.sh" wait a ;;
        b) local db; db=$( [[ $2 == pm-* ]] && echo mongo || echo b )
           "$script_dir/transfer-db.sh" start "$db" && "$script_dir/transfer-db.sh" wait "$db" ;;
    esac
}

kills() {
    [ -s "$KILLS" ] || echo "design,what,repeat,workers,batch,killed_at_a,down_a,down_b,down_sum,down_pending,seconds,service_exit,reconcile_a,reconcile_b,reconcile_sum,reconciled" >"$KILLS"
    local repeat design what workers args dbargs watcher service start killed_at down row check end
    for repeat in $(seq "${FIRST_REPEAT:-1}" "$REPEATS"); do
        for design in $DESIGNS; do
            workers=$(best_workers "$design")
            [ -n "$workers" ] || { echo "no sweep-fast result for $design" >&2; continue; }
            args=$(design_args "$design")
            dbargs=$(db_args "$design")
            for what in ${KILL_WHAT:-service a b}; do
                echo "== $design, kill $what, repeat $repeat, $workers workers" >&2
                reset_or_die "$design" "$UNITS"
                local timeline=$TIMELINES/$design-$what-$repeat.csv
                # shellcheck disable=SC2086
                "$T" watch $dbargs >"$timeline" 2>/dev/null &
                watcher=$!
                start=$(date +%s.%N)
                # shellcheck disable=SC2086
                "$T" run $args --workers "$workers" --batch "$FAST_BATCH" --label "$design-$what" \
                    >"$HLS_DATA/taskadv2-kill-run.csv" 2>>"$HLS_DATA/taskadv2-run.log" &
                service=$!
                # shellcheck disable=SC2086
                killed_at=$("$T" watch $dbargs --until-a "$KILL_AT" --interval 0.05 2>/dev/null | tail -n 1 | cut -d, -f2)
                down=",,,"
                case $what in
                    service)
                        kill -9 "$service"
                        wait "$service" 2>/dev/null
                        sleep 1
                        # shellcheck disable=SC2086
                        down=$("$T" status $dbargs 2>/dev/null | tail -n 1)
                        # shellcheck disable=SC2086
                        "$T" run $args --workers "$workers" --batch "$FAST_BATCH" --label "$design-$what" \
                            >"$HLS_DATA/taskadv2-kill-run.csv" 2>>"$HLS_DATA/taskadv2-run.log" &
                        service=$!
                        ;;
                    a | b)
                        kill_target "$what" "$design" >&2
                        sleep "$DOWN_FOR"
                        start_target "$what" "$design" >&2
                        ;;
                esac
                wait "$service"
                local exit_code=$?
                end=$(date +%s.%N)
                kill "$watcher" 2>/dev/null
                wait "$watcher" 2>/dev/null
                # shellcheck disable=SC2086
                check=$("$T" reconcile $dbargs --units "$UNITS" 2>/dev/null)
                row="$design,$what,$repeat,$workers,$FAST_BATCH,$killed_at,$down,$(awk -v a="$start" -v b="$end" 'BEGIN { printf "%.3f", b - a }'),$exit_code,$(cut -d, -f3,4,5 <<<"$check"),${check##*,}"
                echo "$row" | tee -a "$KILLS" >&2
            done
        done
    done
}

for part in $parts; do
    case $part in
        sweep-slow)
            sweep_header
            for design in $DESIGNS; do
                sweep slow "$SLOW_UNITS" 1 1 "$design"
            done
            ;;
        sweep-fast)
            sweep_header
            for repeat in $(seq 1 "$REPEATS"); do
                for design in $DESIGNS; do
                    sweep fast "$UNITS" "$FAST_BATCH" "$repeat" "$design"
                done
            done
            ;;
        kills) kills ;;
        *) echo "unknown part: $part" >&2; exit 2 ;;
    esac
done
echo "wrote $SWEEP and $KILLS" >&2
