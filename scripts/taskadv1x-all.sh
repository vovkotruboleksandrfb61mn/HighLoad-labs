#!/usr/bin/env bash
# Task Adv 1 extras: every measurement in one go, for an unattended run.
#
#   scripts/taskadv1x-all.sh [part ...]   (reads failures methods mapstores)
#
# Builds the hazelcast-ext jar, starts PostgreSQL and a fresh cluster (member
# logs in .data/hz-logs), logs /proc/loadavg every 10 s to
# reports/logs/taskadv1x-loadavg.txt, and before every part warms the
# cluster up (the first thousands of MapStore calls after a start are much
# slower: JIT, first SQL queries). Then runs the parts' scripts in turn;
# a failed part does not stop the others. Each part appends to its CSV.
set -uo pipefail

script_dir=$(cd "$(dirname "$0")" && pwd)
if [ -z "${HLS_PG_JDBC_JAR:-}" ] && [ -z "${HLS_ADV1_REEXEC:-}" ] && command -v direnv >/dev/null; then
    HLS_ADV1_REEXEC=1 exec direnv exec "$script_dir/.." "$0" "$@"
fi
export HLS_IO_URING=${HLS_IO_URING:-0}
. "$script_dir/env.sh"
parts=${*:-reads failures methods mapstores}
LOAD_LOG=$HLS_ROOT/reports/logs/taskadv1x-loadavg.txt

hz() { HLS_LOG_DIR="$HLS_DATA/hz-logs" "$HLS_ROOT/scripts/hz.sh" "$@"; }

(while true; do printf '%s %s\n' "$(date -u +%H:%M:%S)" "$(cut -d' ' -f1-3 /proc/loadavg)"; sleep 10; done) >>"$LOAD_LOG" &
logger=$!
trap 'kill $logger 2>/dev/null; hls_stop_server' EXIT

"$script_dir/build-hz-ext.sh"
hls_build_release --product counter-server
hls_build_release --product loadgen
hls_build_release --product cache-check
"$HLS_ROOT/scripts/pg.sh" start >/dev/null
hz stop
hz start

warm_up() {
    local store
    echo "== warm-up" >&2
    for store in hazelcast-write-through hazelcast-write-behind; do
        hls_start_server "$store"
        "$HLS_BIN/loadgen" --clients 10 --requests 1000 --user-id 9000 --distinct-users \
            --url "$SERVER_URL" --store-label warm-up >/dev/null
        "$HLS_BIN/loadgen" --clients 10 --requests 300 --user-id 9000 \
            --url "$SERVER_URL" --store-label warm-up >/dev/null
        hls_stop_server
    done
}

for part in $parts; do
    hz status >/dev/null || hz start
    warm_up
    printf '== part %s, %s UTC\n' "$part" "$(date -u +%H:%M:%S)" >&2
    "$script_dir/taskadv1x-$part.sh" || echo "part $part failed" >&2
done
printf '== done, %s UTC\n' "$(date -u +%H:%M:%S)" >&2
