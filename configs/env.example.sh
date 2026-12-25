# Environment for comet-bench. Copy to configs/env.sh, edit the paths, then `source configs/env.sh`.
# Put BENCH_DIR on a large local disk outside the checkout. Size it for the SF1000 warehouse plus staging and Spark
# scratch: v4.py wants 600 GiB free before each load batch, and worker.py stops with less than 200 GiB free.

export BENCH_DIR=/path/to/bench               # state: runs/, evidence/, tmp/
export PILOT_HOME=$BENCH_DIR/home             # PySpark installs, pinned jars and SQL, sf1000/ warehouse, build/
export BENCH_EVIDENCE=$BENCH_DIR/evidence     # NAME.sha256 and build_NAME.rc for every jar in build/
export JAVA_HOME=/path/to/jdk-17              # the published runs used Amazon Corretto 17.0.21.1.2
export TMPDIR=$BENCH_DIR/tmp PYTHONDONTWRITEBYTECODE=1
# Comet extracts libcomet.so into java.io.tmpdir; the runners check that the loaded library lives under
# BENCH_LIB_PREFIX (default: $BENCH_DIR/) and that its sha256 equals the built one.
export JAVA_TOOL_OPTIONS="-Djava.io.tmpdir=$BENCH_DIR/tmp"
export BENCH_LIB_PREFIX=$BENCH_DIR/
# Free text recorded in every job.json (limits.host). Describe the machine, e.g. "n2-standard-128".
export BENCH_HOST_LABEL="unspecified"
# Python packages installed by harness/prepare.py; stages.py needs zstandard in $PILOT_HOME/analysis.
export PYTHONPATH="$PILOT_HOME/analysis:$PILOT_HOME/helpers"
# Native builds (build/build_native.sh): the published builds used rustc 1.100.1 and protoc 4.29.3.
export RUSTUP_TOOLCHAIN=1.100.1 PROTOC=/path/to/protoc-4.29.3 RUSTFLAGS="-Ctarget-cpu=native"
export PATH="$JAVA_HOME/bin:$PATH"
ulimit -n "$(ulimit -Hn)"
mkdir -p "$TMPDIR" "$BENCH_EVIDENCE"
