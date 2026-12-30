"""One-time local setup: let PySpark 4.x run on the slim Java runtime from `jdk4py`.

Spark's launcher always adds `--add-modules=jdk.incubator.vector`, and jdk4py's
jlink'd runtime doesn't include that incubator module, so the JVM refuses to
start. This rewrites that one constant in the launcher jar to a harmless
same-length system property. The original jar is kept as *.orig.

    python setup_spark.py
"""
import glob
import os
import shutil
import zipfile

import pyspark

OLD, NEW = b"--add-modules=jdk.incubator.vector", b"-Dmigraproof.no.vector.module=true"
assert len(OLD) == len(NEW)

for jar in glob.glob(os.path.join(os.path.dirname(pyspark.__file__), "jars", "spark-launcher_*.jar")):
    bak = jar + ".orig"
    if not os.path.exists(bak):
        shutil.copy2(jar, bak)
    tmp = jar + ".tmp"
    n = 0
    with zipfile.ZipFile(bak) as zin, zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED) as zout:
        for item in zin.infolist():
            data = zin.read(item.filename)
            if OLD in data:
                data, n = data.replace(OLD, NEW), n + 1
            zout.writestr(item, data)
    os.replace(tmp, jar)
    print(f"patched {n} class(es) in {os.path.basename(jar)}")
