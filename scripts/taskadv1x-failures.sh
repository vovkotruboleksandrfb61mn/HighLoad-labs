#!/usr/bin/env bash
# Task Adv 1, extra: the cached counter under failures.
#
#   scripts/taskadv1x-failures.sh [scenario ...]   (all by default)
#
# Every scenario starts a fresh cluster, sets USERS users (2000...) to 0 in
# the table and runs loadgen's mixed run with 10 clients x REQUESTS
# increments of random users, counting failed requests instead of stopping
# (--tolerate-errors). DISRUPT_AFTER s into the run:
#   wb-kill-one   likes_write_behind; member 3 gets SIGKILL and is started
#                 again DOWN_FOR s later
#   wb-kill-two   likes_write_behind; members 2 and 3 get SIGKILL at once
#                 (some partitions lose their owner and their backup)
#   wt-kill-two   the same with likes_write_through
#   wt-db-down    likes_write_through; PostgreSQL is stopped for DOWN_FOR s
#   wb-db-down    the same with likes_write_behind
# counter-server is connected to member 1, which is never killed. After the
# run: the sum of the counters in the map (loadgen's final_sum) against the
# acknowledged increments, then cache-check (waits up to 60 s for the table)
# and the sum in the table.
# Rows go to $OUT (reports/data/taskadv1x-failures.csv), succeeded and
# failed requests per 100 ms to $TIMELINE_DIR/<scenario>-<repeat>.csv.
#
# Needs PostgreSQL; restarts the Hazelcast cluster (member logs in
# .data/hz-logs). Overridable: USERS (100), REQUESTS (10000), REPEATS (3),
# DISRUPT_AFTER (5), DOWN_FOR (10), OUT, TIMELINE_DIR.
set -euo pipefail

script_dir=$(cd "$(dirname "$0")" && pwd)
if [ -z "${HLS_PG_JDBC_JAR:-}" ] && [ -z "${HLS_ADV1_REEXEC:-}" ] && command -v direnv >/dev/null; then
    HLS_ADV1_REEXEC=1 exec direnv exec "$script_dir/.." "$0" "$@"
fi
export HLS_IO_URING=${HLS_IO_URING:-0}
. "$script_dir/env.sh"
export HLS_LOG_DIR_HZ="$HLS_DATA/hz-logs"

USERS=${USERS:-100}
REQUESTS=${REQUESTS:-10000}
REPEATS=${REPEATS:-3}
DISRUPT_AFTER=${DISRUPT_AFTER:-5}
DOWN_FOR=${DOWN_FOR:-10}
OUT=${OUT:-$HLS_ROOT/reports/data/taskadv1x-failures.csv}
TIMELINE_DIR=${TIMELINE_DIR:-$HLS_ROOT/reports/data/taskadv1x-failures}
FIRST=2000
LAST=$((FIRST + USERS - 1))
scenarios=${*:-wb-kill-one wb-kill-two wt-kill-two wt-db-down wb-db-down}

hls_build_release --product counter-server
hls_build_release --product loadgen
hls_build_release --product cache-check
mkdir -p "$(dirname "$OUT")" "$TIMELINE_DIR"
trap hls_stop_server EXIT

hz() { HLS_LOG_DIR="$HLS_LOG_DIR_HZ" "$HLS_ROOT/scripts/hz.sh" "$@"; }
psql_value() { "$HLS_ROOT/scripts/pg.sh" psql -At -c "$1"; }

disrupt() {
    local scenario=$1
    sleep "$DISRUPT_AFTER"
    case $scenario in
        wb-kill-one)
            hz kill 3
            sleep "$DOWN_FOR"
            hz start-member 3
            ;;
        *-kill-two)
            hz kill 2 3
            sleep "$DOWN_FOR"
            hz start-member 2
            hz start-member 3
            ;;
        *-db-down)
            "$HLS_ROOT/scripts/pg.sh" stop
            sleep "$DOWN_FOR"
            "$HLS_ROOT/scripts/pg.sh" start >/dev/null 2>&1
            ;;
    esac
}

header=true
[ -s "$OUT" ] && header=false
"$HLS_ROOT/scripts/pg.sh" start >/dev/null 2>&1
for repeat in $(seq 1 "$REPEATS"); do
    for scenario in $scenarios; do
        case $scenario in
            wb-*) store=hazelcast-write-behind; map=likes_write_behind ;;
            wt-*) store=hazelcast-write-through; map=likes_write_through ;;
            *) echo "unknown scenario: $scenario" >&2; exit 2 ;;
        esac
        echo "== $scenario, repeat $repeat" >&2
        hz stop
        hz start >/dev/null 2>&1
        psql_value "INSERT INTO user_likes (user_id, likes) SELECT g, 0 FROM generate_series($FIRST, $LAST) g
                    ON CONFLICT (user_id) DO UPDATE SET likes = 0" >/dev/null
        hls_start_server "$store"
        disrupt "$scenario" >&2 &
        disruptor=$!
        output=$("$HLS_BIN/loadgen" --header --clients 10 --requests "$REQUESTS" --user-id "$FIRST" --users "$USERS" \
            --no-reset --tolerate-errors --seed "$repeat" --timeline-out "$TIMELINE_DIR/$scenario-$repeat.csv" \
            --url "$SERVER_URL" --store-label "$scenario") || true
        wait "$disruptor" || echo "disruption of $scenario failed" >&2
        hls_stop_server
        check=$("$HLS_BIN/cache-check" --map "$map" --users "$(seq -s, "$FIRST" "$LAST")" --wait 60 \
            --hz-address "$HZ_ADDRESS" --pg-url "$PG_URL" 2>/dev/null) || true
        # imap,db_after_wait,waited_seconds,equal per user -> sums, slowest, all equal
        summary=$(awk -F, '{ map += $4; db += $6; if ($7 > slow) slow = $7; if ($8 != "true") bad++ }
            END { printf "%d,%d,%.2f,%s", map, db, slow, (bad ? "false" : "true") }' <<<"$check")
        if $header; then
            printf 'repeat,scenario,%s,map_sum_after,db_sum,db_waited_seconds,map_equals_db\n' \
                "$(sed -n 1p <<<"$output")" >"$OUT"
            header=false
        fi
        printf '%s,%s,%s,%s\n' "$repeat" "$scenario" "$(sed -n 2p <<<"$output")" "$summary" | tee -a "$OUT" >&2
    done
done
hz stop
hz start >/dev/null 2>&1
echo "wrote $OUT" >&2
