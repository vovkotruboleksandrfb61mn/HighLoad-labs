#!/usr/bin/env bash
# Task Adv 1, extra: write-behind settings and MapStore implementations.
#
#   scripts/taskadv1x-mapstores.sh [map ...]
#
# For every map (MAPS below, deploy/hazelcast-node*.yaml), with 1 user and
# with 10 users: counter-server on that map and loadgen's mixed run with 10
# clients x REQUESTS increments of a random one of the users, failed
# requests counted (--tolerate-errors). Before a run the users are set to 0
# in the table and the map is evicted; after it cache-check waits (up to
# DRAIN_LIMIT s) until the table holds the map's values, and the rows
# written into user_likes are counted (pg_stat_user_tables), so a run shows
# its speed, how long the table took to catch up and how many writes it cost.
#
# Default maps: likes_write_through, likes_write_behind (5 s),
# likes_wb_delay1, likes_wb_delay30, likes_wb_every_change (no coalescing),
# likes_wb_every_change_batch (no coalescing, batches of 1000), and, when
# the members have the hazelcast-ext jar, likes_wt_own and likes_wb_own (our
# JDBC MapStore). Rows go to $OUT (reports/data/taskadv1x-mapstores.csv).
#
# Needs PostgreSQL and the Hazelcast cluster. Overridable: REQUESTS (10000),
# REPEATS (3), USER_COUNTS ("1 10"), DRAIN_LIMIT (900), OUT.
set -euo pipefail

script_dir=$(cd "$(dirname "$0")" && pwd)
if [ -z "${HLS_PG_JDBC_JAR:-}" ] && [ -z "${HLS_ADV1_REEXEC:-}" ] && command -v direnv >/dev/null; then
    HLS_ADV1_REEXEC=1 exec direnv exec "$script_dir/.." "$0" "$@"
fi
export HLS_IO_URING=${HLS_IO_URING:-0}
. "$script_dir/env.sh"

REQUESTS=${REQUESTS:-10000}
REPEATS=${REPEATS:-3}
USER_COUNTS=${USER_COUNTS:-"1 10"}
DRAIN_LIMIT=${DRAIN_LIMIT:-900}
OUT=${OUT:-$HLS_ROOT/reports/data/taskadv1x-mapstores.csv}
FIRST=3000
default_maps="likes_write_through likes_write_behind likes_wb_delay1 likes_wb_delay30 likes_wb_every_change likes_wb_every_change_batch"
if grep -q likes_wt_own "$HLS_ROOT/deploy/hazelcast-node1.yaml" && [ -f "$HLS_ROOT/.build/hazelcast-ext/hazelcast-ext.jar" ]; then
    default_maps+=" likes_wt_own likes_wb_own"
fi
maps=${*:-$default_maps}

hls_build_release --product counter-server
hls_build_release --product loadgen
hls_build_release --product cache-check
mkdir -p "$(dirname "$OUT")"
trap hls_stop_server EXIT

psql_value() { "$HLS_ROOT/scripts/pg.sh" psql -At -c "$1"; }
rows_written() {
    psql_value "SELECT n_tup_ins + n_tup_upd FROM pg_stat_user_tables WHERE relname = 'user_likes'"
}

header=true
[ -s "$OUT" ] && header=false
for repeat in $(seq 1 "$REPEATS"); do
    for users in $USER_COUNTS; do
        last=$((FIRST + users - 1))
        for map in $maps; do
            echo "== $map, $users user(s), repeat $repeat" >&2
            psql_value "INSERT INTO user_likes (user_id, likes) SELECT g, 0 FROM generate_series($FIRST, $last) g
                        ON CONFLICT (user_id) DO UPDATE SET likes = 0" >/dev/null
            "$HLS_BIN/cache-check" --map "$map" --evict-only --hz-address "$HZ_ADDRESS" --pg-url "$PG_URL"
            hls_start_server "hazelcast-map-$map"
            sleep 11
            written_before=$(rows_written)
            output=$("$HLS_BIN/loadgen" --header --clients 10 --requests "$REQUESTS" --user-id "$FIRST" --users "$users" \
                --no-reset --tolerate-errors --seed "$repeat" --url "$SERVER_URL" --store-label "$map") || true
            hls_stop_server
            check=$("$HLS_BIN/cache-check" --map "$map" --users "$(seq -s, "$FIRST" "$last")" --wait "$DRAIN_LIMIT" \
                --hz-address "$HZ_ADDRESS" --pg-url "$PG_URL" 2>/dev/null) || true
            summary=$(awk -F, '{ map += $4; db += $6; if ($7 > slow) slow = $7; if ($8 != "true") bad++ }
                END { printf "%d,%d,%.2f,%s", map, db, slow, (bad ? "false" : "true") }' <<<"$check")
            sleep 11
            written=$(( $(rows_written) - written_before ))
            if $header; then
                printf 'repeat,%s,map_sum,db_sum,db_waited_seconds,map_equals_db,db_rows_written\n' \
                    "$(sed -n 1p <<<"$output")" >"$OUT"
                header=false
            fi
            printf '%s,%s,%s,%s\n' "$repeat" "$(sed -n 2p <<<"$output")" "$summary" "$written" | tee -a "$OUT" >&2
        done
    done
done
echo "wrote $OUT" >&2
