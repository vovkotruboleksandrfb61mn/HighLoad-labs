#!/usr/bin/env bash
# Task Adv 2, harder failures than one kill at A = 500 000.
#
#   scripts/taskadv2-chaos.sh [part ...]       (chaos negative by default)
#
# chaos      for every design of CHAOS_DESIGNS: two service instances work on
#            the same databases at once (WORKERS each), each restarted by its
#            supervisor whenever it dies, while faults hit at random moments
#            (a pause of GAP_MIN...GAP_MAX s between them) until MAX_FAULTS
#            faults; then the run finishes undisturbed and is reconciled.
#            The faults (picked at random, seeded by SEED):
#              kill-service    SIGKILL one instance; its supervisor starts it
#                              again DOWN_MIN...DOWN_MAX s later
#              pause-service   SIGSTOP one instance for PAUSE_MIN...PAUSE_MAX s
#                              (a process that stalls, e.g. a long GC pause,
#                              and then goes on as if nothing happened)
#              kill-a          SIGKILL database A, start it DOWN s later
#              pause-a         SIGSTOP database A for PAUSE s
#              kill-b, pause-b the same for PostgreSQL B (PP designs)
#              kill-primary    SIGKILL the MongoDB primary (PM designs): the
#                              other two elect a new one; the node is started
#                              again DOWN s later
#              pause-primary   SIGSTOP the primary for PAUSE s: a new primary
#                              is elected while the old one still believes it
#                              is primary
#              isolate-primary freeze both secondaries for PAUSE s while the
#                              primary goes on alone, then SIGKILL the
#                              primary and let the secondaries go on: they
#                              elect a new primary without what the old one
#                              wrote alone, and the old one, started DOWN s
#                              later, rolls that back (a network partition
#                              of the primary, as in Task 4)
#                              (if the old primary comes back before the
#                              other two hold an election, it wins it with
#                              the longest oplog and keeps what it wrote)
#              partition-primary
#                              the same, but the old primary is started only
#                              after the other two have elected a new one
#                              and DOWN s more have passed: what it wrote
#                              alone is rolled back
#              kill-mongo      SIGKILL all three mongod, start them DOWN s later
#            -> reports/data/taskadv2-chaos.csv, and per design the faults
#            (taskadv2-chaos/<design>-faults.csv) and A, B, A + B every 0.5 s
#            (taskadv2-chaos/<design>-timeline.csv); with SEED other than 1
#            the names end in -seed<SEED>
#
# negative   the journal design with one part broken on purpose (transfer run
#            --unsafe), under the fault that part protects against, plus the
#            correct design under the same faults; one instance, NEG_FAULTS
#            faults NEG_EVERY s apart from NEG_FIRST s on:
#              split-debit   kill-service   debit and journal in two transactions
#              blind-credit  kill-service   credit not idempotent
#              mark-first    kill-service   done-mark before the credit
#              async-a       kill-a         synchronous_commit = off on A
#              async-b       kill-b         synchronous_commit = off on B
#              w1            isolate-primary, partition-primary
#                                           ledger credits with w: 1 (pm-ledger)
#            -> reports/data/taskadv2-negative.csv, faults and timelines in
#            taskadv2-negative/
#
# Overridable: CHAOS_FAULTS (the faults to pick from, all that fit the
# design by default), CHAOS_SUFFIX (added to the chaos file names),
# UNITS (1000000), CHAOS_DESIGNS ("pp-journal pp-2pc pm-ledger
# pm-txn"), WORKERS (4 per instance; pm-txn 1), BATCH (50), MAX_FAULTS (40),
# GAP_MIN/GAP_MAX (2/8 s), DOWN_MIN/DOWN_MAX (1/8 s), PAUSE_MIN/PAUSE_MAX
# (5/25 s: around the 10 s step timeout and the 15 s recovery age), SEED (1:
# seeds the choice of the faults, their targets and durations),
# NEG_WORKERS (8), NEG_BATCH (100), NEG_FAULTS (5), NEG_FIRST (5),
# NEG_EVERY (8), NEGATIVE (the list of "flaw:design:fault" to run), OUT_DIR.
set -uo pipefail

script_dir=$(cd "$(dirname "$0")" && pwd)
if ! command -v pg_ctl >/dev/null && [ -z "${HLS_TRANSFER_REEXEC:-}" ] && command -v direnv >/dev/null; then
    HLS_TRANSFER_REEXEC=1 exec direnv exec "$script_dir/.." "$0" "$@"
fi
export HLS_IO_URING=${HLS_IO_URING:-0}
. "$script_dir/env.sh"
# A decimal point in $EPOCHREALTIME and in awk, whatever the locale.
export LC_ALL=C
# The node logs of restarted mongod go where transfer-db.sh puts them, not
# into the Task 4 transcripts in reports/logs.
export MONGO_LOG_DIR=$HLS_ROOT/.data/mongo-logs

UNITS=${UNITS:-1000000}
CHAOS_DESIGNS=${CHAOS_DESIGNS:-"pp-journal pp-2pc pm-ledger pm-txn"}
BATCH=${BATCH:-50}
MAX_FAULTS=${MAX_FAULTS:-40}
GAP_MIN=${GAP_MIN:-2}
GAP_MAX=${GAP_MAX:-8}
DOWN_MIN=${DOWN_MIN:-1}
DOWN_MAX=${DOWN_MAX:-8}
PAUSE_MIN=${PAUSE_MIN:-5}
PAUSE_MAX=${PAUSE_MAX:-25}
SEED=${SEED:-1}
NEG_WORKERS=${NEG_WORKERS:-8}
NEG_BATCH=${NEG_BATCH:-100}
NEG_FAULTS=${NEG_FAULTS:-5}
NEG_FIRST=${NEG_FIRST:-5}
NEG_EVERY=${NEG_EVERY:-8}
NEGATIVE=${NEGATIVE:-"none:pp-journal:kill-service split-debit:pp-journal:kill-service blind-credit:pp-journal:kill-service mark-first:pp-journal:kill-service none:pp-journal:kill-a async-a:pp-journal:kill-a none:pp-journal:kill-b async-b:pp-journal:kill-b none:pm-ledger:isolate-primary w1:pm-ledger:isolate-primary none:pm-ledger:partition-primary w1:pm-ledger:partition-primary"}
OUT_DIR=${OUT_DIR:-$HLS_ROOT/reports/data}
CHAOS=$OUT_DIR/taskadv2-chaos.csv
CHAOS_DIR=$OUT_DIR/taskadv2-chaos
NEG=$OUT_DIR/taskadv2-negative.csv
NEG_DIR=$OUT_DIR/taskadv2-negative
LOG=$HLS_DATA/taskadv2-chaos.log
WORK=$HLS_DATA/chaos
parts=${*:-chaos negative}

T=$HLS_BIN/transfer
DB=$script_dir/transfer-db.sh
MONGO=$script_dir/mongo.sh
hls_build_release --product transfer >&2
mkdir -p "$OUT_DIR" "$CHAOS_DIR" "$NEG_DIR" "$HLS_DATA" "$WORK"

design_args() {
    case $1 in
        pp-journal) echo "--target postgres" ;;
        pp-2pc) echo "--target postgres --design twophase" ;;
        pm-txn) echo "--target mongo --mongo-mode transaction" ;;
        pm-ledger) echo "--target mongo --mongo-mode ledger" ;;
        *) echo "unknown design: $1" >&2; return 1 ;;
    esac
}
db_args() { design_args "$1" | sed 's/ --design twophase//'; }

now() { awk -v s="$START" -v n="$EPOCHREALTIME" 'BEGIN { printf "%.2f", n - s }'; }
between() { echo $((RANDOM % ($2 - $1 + 1) + $1)); }

# Every database up and running, nothing paused.
all_up() {
    "$DB" resume a b 2>/dev/null
    local n
    for n in 1 2 3; do "$MONGO" resume-node "$n" 2>/dev/null; done
    "$DB" start >&2 2>/dev/null
    "$DB" wait a b mongo >&2 || { echo "the databases do not come up" >&2; exit 1; }
}

reset_or_die() {
    # shellcheck disable=SC2046
    "$T" reset $(db_args "$1") --units "$UNITS" >/dev/null 2>>"$LOG" \
        || { echo "transfer reset failed for $1" >&2; exit 1; }
}

# supervise instance design workers batch [flaw]: runs the service until it
# exits with success, starting it again DOWN s after every death. The pid of
# the running service is in $WORK/service-<instance>.pid while it runs.
supervise() {
    local instance=$1 design=$2 workers=$3 batch=$4 flaw=${5:-} pid rc restarts=0
    local unsafe=()
    [ -n "$flaw" ] && [ "$flaw" != none ] && unsafe=(--unsafe "$flaw")
    while true; do
        # shellcheck disable=SC2046
        "$T" run $(design_args "$design") --workers "$workers" --batch "$batch" "${unsafe[@]}" \
            --label "instance-$instance" >>"$WORK/service-$instance.out" 2>>"$LOG" &
        pid=$!
        echo "$pid" >"$WORK/service-$instance.pid"
        wait "$pid"
        rc=$?
        rm -f "$WORK/service-$instance.pid"
        [ "$rc" -eq 0 ] && break
        restarts=$((restarts + 1))
        echo "$(date +%T) instance $instance exited with $rc; restart $restarts" >>"$LOG"
        sleep "$(between "$DOWN_MIN" "$DOWN_MAX")"
    done
    echo "$restarts" >"$WORK/service-$instance.done"
}

primary_node() { "$MONGO" primary 2>/dev/null | sed -n 's/^primary: node\([123]\).*/\1/p'; }

# fault name: applies it (blocking for its whole duration) and sets
# FAULT to "target,seconds" for the log, or to nothing when it could not be
# applied. Runs in the experiment's shell, so the seeded RANDOM picks the
# instance and the durations too.
fault() {
    local name=$1 instance pid seconds node
    FAULT=""
    case $name in
        kill-service | pause-service)
            instance=$(between 1 "$INSTANCES")
            pid=$(cat "$WORK/service-$instance.pid" 2>/dev/null) || return 0
            kill -0 "$pid" 2>/dev/null || return 0
            if [ "$name" = kill-service ]; then
                kill -9 "$pid"
                FAULT="instance-$instance,"
            else
                seconds=$(between "$PAUSE_MIN" "$PAUSE_MAX")
                kill -STOP "$pid"
                sleep "$seconds"
                kill -CONT "$pid"
                FAULT="instance-$instance,$seconds"
            fi
            ;;
        kill-a | kill-b)
            seconds=$(between "$DOWN_MIN" "$DOWN_MAX")
            "$DB" kill "${name#kill-}" &>>"$LOG"
            sleep "$seconds"
            "$DB" start "${name#kill-}" &>>"$LOG"
            FAULT="${name#kill-},$seconds"
            ;;
        pause-a | pause-b)
            seconds=$(between "$PAUSE_MIN" "$PAUSE_MAX")
            "$DB" pause "${name#pause-}" &>>"$LOG"
            sleep "$seconds"
            "$DB" resume "${name#pause-}" &>>"$LOG"
            FAULT="${name#pause-},$seconds"
            ;;
        kill-primary | pause-primary)
            node=$(primary_node) || return 0
            [ -n "$node" ] || return 0
            if [ "$name" = kill-primary ]; then
                seconds=$(between "$DOWN_MIN" "$DOWN_MAX")
                "$MONGO" kill-node "$node" &>>"$LOG"
                sleep "$seconds"
                "$MONGO" start-node "$node" &>>"$LOG"
            else
                seconds=$(between "$PAUSE_MIN" "$PAUSE_MAX")
                "$MONGO" pause-node "$node" &>>"$LOG"
                sleep "$seconds"
                "$MONGO" resume-node "$node" &>>"$LOG"
            fi
            FAULT="node$node,$seconds"
            ;;
        isolate-primary | partition-primary)
            node=$(primary_node)
            [ -n "$node" ] || return 0
            local others=() n
            for n in 1 2 3; do [ "$n" = "$node" ] || others+=("$n"); done
            seconds=$(between "$PAUSE_MIN" "$PAUSE_MAX")
            for n in "${others[@]}"; do "$MONGO" pause-node "$n" &>>"$LOG"; done
            sleep "$seconds"
            "$MONGO" kill-node "$node" &>>"$LOG"
            for n in "${others[@]}"; do "$MONGO" resume-node "$n" &>>"$LOG"; done
            [ "$name" = partition-primary ] && "$MONGO" wait-primary &>>"$LOG"
            sleep "$(between "$DOWN_MIN" "$DOWN_MAX")"
            "$MONGO" start-node "$node" &>>"$LOG"
            FAULT="node$node,$seconds"
            ;;
        kill-mongo)
            seconds=$(between "$DOWN_MIN" "$DOWN_MAX")
            "$DB" kill mongo &>>"$LOG"
            sleep "$seconds"
            "$DB" start mongo &>>"$LOG"
            FAULT="all,$seconds"
            ;;
    esac
}

running() {
    local i
    for i in $(seq "$INSTANCES"); do
        [ -e "$WORK/service-$i.done" ] || return 0
    done
    return 1
}

# experiment design workers batch flaw faults first every "fault ..." events timeline
# Runs INSTANCES supervised instances and injects the faults; prints
# "seconds,faults,restarts". RANDOM is seeded with SEED here (a command
# substitution runs in a subshell, which bash seeds anew).
experiment() {
    local design=$1 workers=$2 batch=$3 flaw=$4 max=$5 first=$6 every=$7 menu=$8 events=$9 timeline=${10}
    RANDOM=$SEED
    local -a faults
    read -r -a faults <<<"$menu"
    rm -f "$WORK"/service-*
    all_up
    reset_or_die "$design"
    START=$EPOCHREALTIME
    # shellcheck disable=SC2046
    "$T" watch $(db_args "$design") --interval 0.5 >"$timeline" 2>/dev/null &
    local watcher=$! i count=0 name result at
    for i in $(seq "$INSTANCES"); do
        # (bash reports each killed service on the supervisor's stderr)
        supervise "$i" "$design" "$workers" "$batch" "$flaw" 2>>"$LOG" &
    done
    echo "seconds,fault,target,duration" >"$events"
    sleep "$first"
    while running && [ "$count" -lt "$max" ]; do
        name=${faults[RANDOM % ${#faults[@]}]}
        at=$(now)
        fault "$name"
        if [ -n "$FAULT" ]; then
            count=$((count + 1))
            echo "$at,$name,$FAULT" >>"$events"
            echo "  $at s: $name $FAULT" >&2
        fi
        [ "$every" = random ] && sleep "$(between "$GAP_MIN" "$GAP_MAX")" || sleep "$every"
    done
    wait_supervisors
    local seconds restarts=0 r
    seconds=$(now)
    kill "$watcher" 2>/dev/null
    wait "$watcher" 2>/dev/null
    for i in $(seq "$INSTANCES"); do
        r=$(cat "$WORK/service-$i.done")
        restarts=$((restarts + r))
    done
    echo "$seconds,$count,$restarts"
}

wait_supervisors() {
    while running; do sleep 1; done
}

reconcile() {
    # shellcheck disable=SC2046
    "$T" reconcile $(db_args "$1") --units "$UNITS" 2>>"$LOG" | cut -d, -f3-
}

chaos() {
    [ -s "$CHAOS" ] || echo "design,instances,workers,batch,seed,faults,seconds,restarts,a,b,sum,pending,journal,credited,ok,menu" >"$CHAOS"
    local design workers menu result check
    INSTANCES=2
    # Seed 1 keeps the plain file names; other seeds add -seed<N>.
    CHAOS_SUFFIX=${CHAOS_SUFFIX:-}
    local suffix=$CHAOS_SUFFIX menu_name=${CHAOS_SUFFIX#-}
    menu_name=${menu_name:-all}
    [ "$SEED" = 1 ] || suffix="$suffix-seed$SEED"
    for design in $CHAOS_DESIGNS; do
        workers=${WORKERS:-$([ "$design" = pm-txn ] && echo 1 || echo 4)}
        case $design in
            pp-*) menu="kill-service pause-service kill-a pause-a kill-b pause-b" ;;
            pm-*) menu="kill-service pause-service kill-a pause-a kill-primary pause-primary isolate-primary partition-primary kill-mongo" ;;
        esac
        menu=${CHAOS_FAULTS:-$menu}
        [ -n "${CHAOS_FAULTS:-}" ] && [ -z "${CHAOS_SUFFIX:-}" ] && { echo "CHAOS_FAULTS needs a CHAOS_SUFFIX" >&2; exit 2; }
        echo "== chaos $design: 2 x $workers workers, batch $BATCH, $MAX_FAULTS faults" >&2
        result=$(experiment "$design" "$workers" "$BATCH" none "$MAX_FAULTS" 3 random "$menu" \
            "$CHAOS_DIR/$design$suffix-faults.csv" "$CHAOS_DIR/$design$suffix-timeline.csv")
        all_up
        check=$(reconcile "$design")
        echo "$design,2,$workers,$BATCH,$SEED,$(cut -d, -f2 <<<"$result"),$(cut -d, -f1 <<<"$result"),$(cut -d, -f3 <<<"$result"),$check,$menu_name" \
            | tee -a "$CHAOS" >&2
    done
}

negative() {
    [ -s "$NEG" ] || echo "flaw,design,fault,faults,seconds,restarts,a,b,sum,pending,journal,credited,ok" >"$NEG"
    local spec flaw design name result check
    INSTANCES=1
    for spec in $NEGATIVE; do
        IFS=: read -r flaw design name <<<"$spec"
        echo "== negative: $flaw, $design, $NEG_FAULTS x $name" >&2
        result=$(experiment "$design" "$NEG_WORKERS" "$NEG_BATCH" "$flaw" "$NEG_FAULTS" "$NEG_FIRST" "$NEG_EVERY" "$name" \
            "$NEG_DIR/$flaw-$design-$name-faults.csv" "$NEG_DIR/$flaw-$design-$name-timeline.csv")
        all_up
        check=$(reconcile "$design")
        echo "$flaw,$design,$name,$(cut -d, -f2 <<<"$result"),$(cut -d, -f1 <<<"$result"),$(cut -d, -f3 <<<"$result"),$check" \
            | tee -a "$NEG" >&2
    done
}

for part in $parts; do
    case $part in
        chaos) chaos ;;
        negative) negative ;;
        *) echo "unknown part: $part (chaos, negative)" >&2; exit 2 ;;
    esac
done
