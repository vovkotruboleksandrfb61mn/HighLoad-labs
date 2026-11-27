#!/usr/bin/env bash
# Task Adv 1, extra: three ways to increment an IMap entry, with write-through
# and with write-behind.
#
#   scripts/taskadv1x-methods.sh [method ...]   (all by default)
#
# Methods (counter-server --hz-method):
#   optimistic       get, then replace(user, old, old + 1), again on a conflict
#   pessimistic      lock(user), get, put, unlock(user)
#   entry-processor  executeOnKey(user, IncrementProcessor): the owning member
#                    adds one itself (hazelcast-ext/, scripts/build-hz-ext.sh)
# For every method, map (likes_write_through, likes_write_behind) and user
# layout (shared: all clients increment user 1; distinct: client i user 1 + i)
# loadgen runs CLIENTS x REQUESTS increments, REPEATS times, and checks the
# result; the conflicts of the optimistic method come from GET /stats, and
# cache-check compares the map with the table afterwards.
# Rows go to $OUT (reports/data/taskadv1x-methods.csv).
#
# Needs PostgreSQL and the Hazelcast cluster with the hazelcast-ext jar.
# Overridable: CLIENTS (10), REQUESTS (10000), REPEATS (3), MAPS, OUT.
set -euo pipefail

script_dir=$(cd "$(dirname "$0")" && pwd)
if [ -z "${HLS_PG_JDBC_JAR:-}" ] && [ -z "${HLS_ADV1_REEXEC:-}" ] && command -v direnv >/dev/null; then
    HLS_ADV1_REEXEC=1 exec direnv exec "$script_dir/.." "$0" "$@"
fi
export HLS_IO_URING=${HLS_IO_URING:-0}
. "$script_dir/env.sh"

CLIENTS=${CLIENTS:-10}
REQUESTS=${REQUESTS:-10000}
REPEATS=${REPEATS:-3}
MAPS=${MAPS:-"likes_write_through likes_write_behind"}
OUT=${OUT:-$HLS_ROOT/reports/data/taskadv1x-methods.csv}
methods=${*:-optimistic pessimistic entry-processor}

hls_build_release --product counter-server
hls_build_release --product loadgen
hls_build_release --product cache-check
mkdir -p "$(dirname "$OUT")"
trap hls_stop_server EXIT

header=true
[ -s "$OUT" ] && header=false
failures=0
for repeat in $(seq 1 "$REPEATS"); do
    for mode in shared distinct; do
        users_args=(--user-id 1)
        users=1
        if [ "$mode" = distinct ]; then
            users_args+=(--distinct-users)
            users=$(seq -s, 1 "$CLIENTS")
        fi
        for map in $MAPS; do
            for method in $methods; do
                echo "== $method, $map, $mode, repeat $repeat" >&2
                HZ_METHOD=$method hls_start_server "hazelcast-map-$map"
                status=0
                output=$("$HLS_BIN/loadgen" --header --clients "$CLIENTS" --requests "$REQUESTS" "${users_args[@]}" \
                    --url "$SERVER_URL" --store-label "$method") || status=$?
                stats=$(curl -sf "$SERVER_URL/stats" | tr -d '\n')
                hls_stop_server
                [ "$status" -eq 0 ] || failures=$((failures + 1))
                check=$("$HLS_BIN/cache-check" --map "$map" --users "$users" --wait 60 \
                    --hz-address "$HZ_ADDRESS" --pg-url "$PG_URL" 2>/dev/null) || failures=$((failures + 1))
                equal=$(awk -F, '$8 != "true" { bad++ } END { print (bad ? "false" : "true") }' <<<"$check")
                conflicts=$(sed -n 's/.*conflicts=\([0-9]*\).*/\1/p' <<<"$stats")
                if $header; then
                    printf 'repeat,users,map,%s,conflicts,map_equals_db\n' "$(sed -n 1p <<<"$output")" >"$OUT"
                    header=false
                fi
                printf '%s,%s,%s,%s,%s,%s\n' "$repeat" "$mode" "$map" "$(sed -n 2p <<<"$output")" \
                    "${conflicts:-0}" "$equal" | tee -a "$OUT" >&2
            done
        done
    done
done
echo "wrote $OUT" >&2
[ "$failures" -eq 0 ] || { echo "$failures run(s) failed or counted wrong" >&2; exit 1; }
