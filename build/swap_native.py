"""Write OUT_JAR = BASE_JAR with only org/apache/comet/linux/amd64/libcomet.so replaced by SO.

Every other entry is copied unchanged (same order, same ZipInfo) and checked afterwards, so two jars made from the
same BASE_JAR differ only in the native library. OUT_JAR must not exist.
usage: python3 swap_native.py SO BASE_JAR OUT_JAR"""
import copy
import sys
import zipfile
from pathlib import Path

so, base, out = sys.argv[1:4]
key = 'org/apache/comet/linux/amd64/libcomet.so'
data = Path(so).read_bytes()
with zipfile.ZipFile(base) as src, zipfile.ZipFile(out, 'x') as dst:
    for i in src.infolist():
        dst.writestr(copy.copy(i), data if key == i.filename else src.read(i))
with zipfile.ZipFile(out) as jar, zipfile.ZipFile(base) as src:
    assert jar.read(key) == data and jar.testzip() is None
    assert [i.filename for i in jar.infolist()] == [i.filename for i in src.infolist()]
    assert all(jar.read(i) == src.read(i) for i in src.namelist() if i != key)
