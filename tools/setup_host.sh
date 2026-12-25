#!/bin/bash
# Toolchain setup on an Ubuntu host (tools only; no data, no builds), as used for the published campaign.
# Everything goes under $BENCH_DIR/build: JDK (Amazon Corretto 17.0.21.1.2), Rust 1.100.1 (rustup, minimal profile),
# and a Python venv with pyspark 4.1.4, zstandard 0.25.0 and duckdb 1.4.4. Needs sudo for apt.
# The Corretto tarball's sha256 is printed; the published campaign used
# d8a350b5988f58e6186ddc1db584af170e9d56862816d4a578e9570d85307e2c.
set -euo pipefail
: "${BENCH_DIR:?set BENCH_DIR (see configs/env.example.sh)}"
Q=$BENCH_DIR; mkdir -p $Q/build $Q/logs $Q/dl
echo "START $(date -u +%FT%TZ)"
sudo apt-get update -qq
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq build-essential pkg-config libssl-dev protobuf-compiler \
  unzip numactl sysstat flex bison byacc python3-venv python3-pip rsync >/dev/null
echo "apt done $(date -u +%FT%TZ)"; protoc --version; gcc --version | head -1
cd $Q/dl
J=amazon-corretto-17.0.21.1.2-linux-x64.tar.gz
curl -fsSL -o $J https://corretto.aws/downloads/resources/17.0.21.1.2/$J
sha256sum $J
mkdir -p $Q/build/jdk && tar xzf $J -C $Q/build/jdk --strip-components=1
$Q/build/jdk/bin/java -version 2>&1
export CARGO_HOME=$Q/build/cargo RUSTUP_HOME=$Q/build/rustup
curl -fsSL https://sh.rustup.rs -o rustup-init.sh
sh rustup-init.sh -y --no-modify-path --profile minimal --default-toolchain 1.100.1 >/dev/null 2>&1
$CARGO_HOME/bin/rustc --version
python3 -m venv $Q/build/py
$Q/build/py/bin/pip install -q pyspark==4.1.4 zstandard==0.25.0 duckdb==1.4.4
$Q/build/py/bin/python -c "import pyspark, duckdb, zstandard; print('pyspark', pyspark.__version__, 'duckdb', duckdb.__version__)"
echo "DONE $(date -u +%FT%TZ)"
