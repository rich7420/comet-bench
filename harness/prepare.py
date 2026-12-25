"""Install a private Spark distribution for each release and verify external inputs."""

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent
PINS = json.loads((ROOT / "pins.json").read_text())
SPARK = {"3.5.10": "3.5_2.12", "4.1.4": "4.1_2.13"}
PARQUET = (*SPARK, "4.3.0")


def sql_text(path):
    text = path.read_text(encoding="utf-8").strip()
    if hashlib.sha256(text.encode()).hexdigest() != PINS["sql"][path.stem]:
        raise ValueError(f"Checksum mismatch for {path.name}")
    return text


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def inputs():
    base = f"https://raw.githubusercontent.com/KubedAI/spark-sql-perf/{PINS['sql_revision']}"
    for q, sha in PINS["sql"].items():
        yield q + ".sql", f"{base}/src/main/resources/tpcds_4_0/{q}.sql", sha
    for jar, sha in PINS["jars"].items():
        artifact, version = jar.removesuffix(".jar").rsplit("-", 1)
        group = "iceberg" if artifact.startswith("iceberg") else "datafusion"
        url = f"https://repo.maven.apache.org/maven2/org/apache/{group}/{artifact}/{version}"
        yield jar, f"{url}/{jar}", sha


def check_input(path, expected):
    if path.suffix == ".sql":
        sql_text(path)
    elif digest(path) != expected:
        raise ValueError(f"Checksum mismatch for {path.name}")


def verify(home, download=False):
    for name, url, expected in inputs():
        dest = home / name
        if download and not dest.exists():
            print("Fetching", name, flush=True)
            with tempfile.TemporaryDirectory(dir=home) as stage:
                tmp = Path(stage) / name
                with urllib.request.urlopen(url, timeout=180) as stream, tmp.open("wb") as out:
                    shutil.copyfileobj(stream, out)
                check_input(tmp, expected)
                tmp.rename(dest)
        else:
            check_input(dest, expected)


def install(target, packages):
    checks = [pkg.replace("-", "_").replace("==", "-") + ".dist-info" for pkg in packages]
    if not target.exists():
        with tempfile.TemporaryDirectory(dir=target.parent) as stage:
            folder = Path(stage) / "deps"
            subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "pip",
                    "install",
                    "--no-cache-dir",
                    "--no-deps",
                    "--target",
                    str(folder),
                    *packages,
                ],
                check=True,
                env={**os.environ, "TMPDIR": stage},
            )
            folder.rename(target)
    if not all((target / check).is_dir() for check in checks):
        raise ValueError(f"Incomplete installation at {target}. Use a fresh PILOT_HOME.")


if __name__ == "__main__":
    home = Path(os.environ["PILOT_HOME"]).resolve()
    home.mkdir(exist_ok=True, parents=True)
    verify(home, download=True)
    install(home / "helpers", ["duckdb==1.4.4", "duckdb-extension-tpcds==1.4.4"])
    for version in PARQUET:
        install(home / version, [f"pyspark=={version}"])
