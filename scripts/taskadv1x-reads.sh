#!/usr/bin/env bash
# Task Adv 1, extra: reads, where a cache is meant to help.
#
#   scripts/taskadv1x-reads.sh
#
# loadgen's mixed run: 10 clients x REQUESTS requests, each for a random one
# of USERS users (1000..1000+USERS-1), a read (GET /count?user_id) with
# probability READ_PERCENT %, else an increment. Configurations:
#   postgres         counter-server --store postgres-users (every request
#                    is a query)
#   hazelcast-warm   likes_write_through, every user read once before the
#                    clock starts, so all reads hit memory
#   hazelcast-cold   likes_write_through, counters set to 0 in the table and
#                    the map evicted: the first read of a user goes through
#                    the MapLoader
# For every run the script also counts what PostgreSQL did meanwhile:
# committed transactions and rows returned (pg_stat_database), so the reads
# a cache took off the database show.
# Rows go to $OUT (reports/data/taskadv1x-reads.csv).
#
# Needs PostgreSQL and the Hazelcast cluster. Overridable: USERS (1000),
# REQUESTS (10000), READ_PERCENTS ("0 50 90 99 100"), REPEATS (3), OUT.
set -euo pipefail

script_dir=$(cd "$(dirname "$0")" && pwd)
if [ -z "${HLS_PG_JDBC_JAR:-}" ] && [ -z "${HLS_ADV1_REEXEC:-}" ] && command -v direnv >/dev/null; then
    HLS_ADV1_REEXEC=1 exec direnv exec "$script_dir/.." "$0" "$@"
fi
export HLS_IO_URING=${HLS_IO_URING:-0}
. "$script_dir/env.sh"

USERS=${USERS:-1000}
REQUESTS=${REQUESTS:-10000}
READ_PERCENTS=${READ_PERCENTS:-"0 50 90 99 100"}
REPEATS=${REPEATS:-3}
OUT=${OUT:-$HLS_ROOT/reports/data/taskadv1x-reads.csv}
FIRST=1000
LAST=$((FIRST + USERS - 1))

hls_build_release --product counter-server
hls_build_release --product loadgen
hls_build_release --product cache-check
mkdir -p "$(dirname "$OUT")"
trap hls_stop_server EXIT

psql_value() { "$HLS_ROOT/scripts/pg.sh" psql -At -c "$1"; }
# Committed transactions and rows returned by the server since its start.
db_counters() {
    psql_value "SELECT xact_commit || ' ' || tup_returned FROM pg_stat_database WHERE datname = 'postgres'"
}
zero_users() {
    psql_value "INSERT INTO user_likes (user_id, likes) SELECT g, 0 FROM generate_series($FIRST, $LAST) g
                ON CONFLICT (user_id) DO UPDATE SET likes = 0" >/dev/null
}

header=true
[ -s "$OUT" ] && header=false
for repeat in $(seq 1 "$REPEATS"); do
    for percent in $READ_PERCENTS; do
        for config in postgres hazelcast-warm hazelcast-cold; do
            args=(--clients 10 --requests "$REQUESTS" --user-id "$FIRST" --users "$USERS" --read-percent "$percent"
                  --seed "$repeat" --no-reset)
            case $config in
                postgres) store=postgres-users ;;
                hazelcast-warm) store=hazelcast-write-through ;;
                hazelcast-cold) store=hazelcast-write-through ;;
            esac
            echo "== $config, $percent % reads, repeat $repeat" >&2
            # Every configuration starts from zeros in the table and an
            # empty map; the warm one then fills the map before the clock.
            zero_users
            "$HLS_BIN/cache-check" --map likes_write_through --evict-only --hz-address "$HZ_ADDRESS" --pg-url "$PG_URL"
            hls_start_server "$store"
            if [ "$config" = hazelcast-warm ]; then
                # Read every user once, outside the run and its counts.
                "$HLS_BIN/loadgen" --clients 1 --requests 1 --user-id "$FIRST" --users "$USERS" --read-percent 100 \
                    --no-reset --warm-all-users --url "$SERVER_URL" --store-label warm-up >/dev/null
            fi
            # Statistics reach pg_stat_database within a second of a
            # backend going idle, up to 10 s for a busy one.
            sleep 11
            read -r xact_before rows_before <<<"$(db_counters)"
            output=$("$HLS_BIN/loadgen" --header "${args[@]}" --url "$SERVER_URL" --store-label "$config")
            hls_stop_server
            sleep 11
            read -r xact_after rows_after <<<"$(db_counters)"
            if $header; then
                printf 'repeat,%s,db_transactions,db_rows_returned\n' "$(sed -n 1p <<<"$output")" >"$OUT"
                header=false
            fi
            printf '%s,%s,%s,%s\n' "$repeat" "$(sed -n 2p <<<"$output")" \
                $((xact_after - xact_before)) $((rows_after - rows_before)) | tee -a "$OUT" >&2
        done
    done
done
echo "wrote $OUT" >&2
