#!/usr/bin/env bash
# Builds hazelcast-ext/ (Task Adv 1 extras: the IncrementProcessor entry
# processor, its DataSerializableFactory and LikesMapStore) into
# .build/hazelcast-ext/hazelcast-ext.jar, which scripts/hz.sh puts on the
# members' CLASSPATH. Needs a JDK 17 or newer (javac, jar): Hazelcast 5.4's
# classes are Java 17 bytecode.
set -euo pipefail
. "$(dirname "$0")/env.sh"

src=$HLS_ROOT/hazelcast-ext/src
out=$HLS_ROOT/.build/hazelcast-ext
javac_bin=
while read -r candidate; do
    major=$("$candidate" -version 2>&1 | sed -n 's/^javac \([0-9]*\).*/\1/p')
    if [ "${major:-0}" -ge 17 ]; then
        javac_bin=$candidate
        break
    fi
done < <(type -ap javac)
[ -n "$javac_bin" ] || { echo "no javac 17 or newer on PATH (nixpkgs jdk21_headless)" >&2; exit 1; }
jar_bin=$(dirname "$javac_bin")/jar

rm -rf "$out/classes"
mkdir -p "$out/classes"
"$javac_bin" --release 17 -d "$out/classes" -cp "$HZ_HOME/lib/hazelcast-5.4.0.jar" \
    $(find "$src" -name '*.java')
"$jar_bin" --create --file "$out/hazelcast-ext.jar" -C "$out/classes" .
echo "built $out/hazelcast-ext.jar" >&2
