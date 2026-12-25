#!/bin/bash
# Build Comet's native library (libcomet.so) from a source tree and swap it into a Comet jar.
#
# usage: build/build_native.sh NAME SRC_TREE BASE_JAR [bench|release]
#   NAME      output basename: $PILOT_HOME/build/NAME.so and $PILOT_HOME/build/NAME.jar
#   SRC_TREE  Comet source tree at the measured commit, with any patch already applied
#   BASE_JAR  Comet jar built with Maven from the same commit, e.g.
#             ./mvnw -B -ntp install -Prelease,spark-4.1 -DskipTests
#             (spark/target/comet-spark-spark4.1_2.13-*-SNAPSHOT.jar). From a source tarball without .git, add
#             -Dmaven.gitcommitid.skip=true: spark/pom.xml runs git-commit-id-maven-plugin.
#   profile   bench (default): the profile of the published jars stock, filters, chunks-v1, chunks:
#               CARGO_PROFILE_RELEASE_LTO=off, CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16, CARGO_PROFILE_RELEASE_DEBUG=false
#             release: no overrides, so [profile.release] in native/Cargo.toml applies
#               (lto = "thin", codegen-units = 1 at the measured commit; jars stock-release, filters-release,
#               chunks-release)
#
# The chunks-logging jar is the chunks jar with recompiled Java classes (docs/reproducibility.md); that step is not
# scripted here.
#
# Writes $BENCH_EVIDENCE/NAME.sha256 (sha256 of NAME.so and NAME.jar), build_NAME.log and build_NAME.rc.
# The runners use a jar only if build_NAME.rc is 0, and check both hashes before every JVM.
# RUSTFLAGS defaults to -Ctarget-cpu=native, as in the published builds. The published builds used
# rustc 1.100.1 and protoc 4.29.3 (set RUSTUP_TOOLCHAIN and PROTOC; see docs/reproducibility.md).
set -uo pipefail
[ $# -ge 3 ] || { sed -n '2,23p' "$0"; exit 2; }
: "${PILOT_HOME:?source configs/env.sh first}" "${BENCH_DIR:?source configs/env.sh first}"
NAME=$1
SRC=$(cd "$2" && pwd)
BASE=$(cd "$(dirname "$3")" && pwd)/$(basename "$3")
PROFILE=${4:-bench}
HERE=$(cd "$(dirname "$0")" && pwd)
W=$PILOT_HOME/build
E=${BENCH_EVIDENCE:-$BENCH_DIR/evidence}
mkdir -p "$W" "$E"
export RUSTFLAGS=${RUSTFLAGS:--Ctarget-cpu=native}
case $PROFILE in
  bench) export CARGO_PROFILE_RELEASE_DEBUG=false CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 ;;
  release) unset CARGO_PROFILE_RELEASE_DEBUG CARGO_PROFILE_RELEASE_LTO CARGO_PROFILE_RELEASE_CODEGEN_UNITS ;;
  *) echo "profile must be bench or release" >&2; exit 2 ;;
esac
build() {
  set -e
  echo "START $(date -u +%FT%TZ) NAME=$NAME PROFILE=$PROFILE RUSTFLAGS=$RUSTFLAGS"
  env | grep '^CARGO_PROFILE' || true
  rustc -Vv; cargo -V
  cd "$SRC/native"
  grep -A6 '^\[profile.release\]' Cargo.toml
  CARGO_TARGET_DIR="$W/target-$NAME" cargo build --locked --release -p datafusion-comet
  cp "$W/target-$NAME/release/libcomet.so" "$W/$NAME.so"
  rm -f "$W/$NAME.jar"
  python3 "$HERE/swap_native.py" "$W/$NAME.so" "$BASE" "$W/$NAME.jar"
  (cd "$W" && sha256sum "$NAME.so" "$NAME.jar") | tee "$E/$NAME.sha256"
  echo "END $(date -u +%FT%TZ)"
}
( build ) > "$E/build_$NAME.log" 2>&1
rc=$?
echo $rc > "$E/build_$NAME.rc"
echo "build $NAME profile=$PROFILE rc=$rc"
tail -3 "$E/build_$NAME.log"
exit $rc
