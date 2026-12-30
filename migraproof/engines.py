"""Engine runners: PostgreSQL (source / legacy warehouse) and Spark SQL (target / Databricks).

Both engines run locally with no Docker:
  * PostgreSQL via the `pgserver` wheel (real Postgres binaries, local data dir)
  * Spark via `pyspark` with a bundled Java runtime from `jdk4py`

Every run returns a Result: either rows + column names, or an error string.
Errors are first-class results: "source raises divide-by-zero, target returns NULL"
is a real migration bug.
"""
from __future__ import annotations

import datetime as dt
import os
import sys
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PGDATA = ROOT / ".pgdata"


@dataclass
class Result:
    columns: list[str] = field(default_factory=list)
    rows: list[tuple] = field(default_factory=list)
    error: str | None = None

    @property
    def ok(self) -> bool:
        return self.error is None

    def short(self, n: int = 8) -> str:
        if self.error:
            return f"ERROR: {self.error[:160]}"
        body = ", ".join(str(r) for r in self.rows[:n])
        more = f" ... (+{len(self.rows) - n})" if len(self.rows) > n else ""
        return f"[{body}{more}]"


def _norm_error(msg: str) -> str:
    first = msg.strip().splitlines()[0] if msg.strip() else msg
    return first[:300]


# --------------------------------------------------------------------------- Postgres
class PgSession:
    """One PostgreSQL connection with the same run() contract as Postgres (one per worker thread)."""

    name = "postgres"
    dialect = "postgres"

    def __init__(self, conn, timeout_ms: int = 10000, setup: str = ""):
        self._conn, self.timeout_ms = conn, timeout_ms
        if setup:
            with conn.cursor() as cur:
                cur.execute(setup)

    def run(self, sql: str, timeout_ms: int | None = None) -> Result:
        try:
            with self._conn.cursor() as cur:
                cur.execute(f"SET statement_timeout = {timeout_ms or self.timeout_ms}")
                cur.execute(sql)
                if cur.description is None:
                    return Result()
                return Result([d.name for d in cur.description], [tuple(r) for r in cur.fetchall()])
        except Exception as e:  # noqa: BLE001
            return Result(error=f"{type(e).__name__}: {_norm_error(str(e))}")

    def close(self):
        try:
            self._conn.close()
        except Exception:
            pass


def _pg_bin(name: str) -> str:
    import pgserver
    return str(Path(pgserver.__file__).parent / "pginstall" / "bin" / name)


def _kill_project_postgres():
    import time

    import psutil

    import pgserver

    bindir = str(Path(pgserver.__file__).parent / "pginstall").lower()
    procs = []
    for p in psutil.process_iter(["exe"]):
        if (p.info.get("exe") or "").lower().startswith(bindir):
            try:
                p.kill()
                procs.append(p)
            except psutil.Error:
                pass
    if procs:
        psutil.wait_procs(procs, timeout=10)
    time.sleep(1.0)


def _recover_pgdata() -> bool:
    """Finish Postgres crash recovery with the server log written OUTSIDE the data dir.

    On Windows, recovery fsyncs every file in the data dir, including the log file pg_ctl holds open there,
    and fails with a sharing violation. Starting once with the log elsewhere lets recovery complete; then
    a clean stop leaves the data dir ready for pgserver again. No data is lost.
    """
    import subprocess
    import time

    _kill_project_postgres()
    (PGDATA / "postmaster.pid").unlink(missing_ok=True)
    log = ROOT / ".pg_recovery.log"
    for attempt in range(3):
        try:
            # Do not capture stdout/stderr on `pg_ctl start`: on Windows, postgres.exe inherits the
            # pipe handles and keeps them open after pg_ctl exits, causing subprocess.run to time out.
            subprocess.run([_pg_bin("pg_ctl.exe"), "-D", str(PGDATA), "-l", str(log), "-w", "-t", "120",
                            "-o", "-p 54329 -h 127.0.0.1", "start"], check=True,
                           stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=150)
            subprocess.run([_pg_bin("pg_ctl.exe"), "-D", str(PGDATA), "-w", "-m", "fast", "stop"],
                           check=True, capture_output=True, timeout=60)
            return True
        except Exception:
            _kill_project_postgres()
            (PGDATA / "postmaster.pid").unlink(missing_ok=True)
            if attempt < 2:
                time.sleep(2.0)
    return False


def _reset_pgdata():
    """Last resort: wipe the data dir (the warehouse must then be reloaded)."""
    import shutil

    _kill_project_postgres()
    shutil.rmtree(PGDATA, ignore_errors=True)
    PGDATA.mkdir(exist_ok=True)


class Postgres:
    name = "postgres"
    dialect = "postgres"

    def __init__(self):
        import pgserver
        import psycopg

        PGDATA.mkdir(exist_ok=True)
        try:
            self._srv = pgserver.get_server(str(PGDATA), cleanup_mode="stop")
        except Exception:
            # pgserver caches the instance in _instances before starting postgres; evict the failed entry
            # so the retry after recovery actually constructs and starts a fresh PostgresServer.
            pgserver.PostgresServer._instances.pop(PGDATA.resolve(), None)
            # Usually an unclean previous stop: recover in place (keeps the loaded warehouse), else wipe.
            if not _recover_pgdata():
                _reset_pgdata()
            self._srv = pgserver.get_server(str(PGDATA), cleanup_mode="stop")
        self._conn = psycopg.connect(self._srv.get_uri(), autocommit=True)

    @property
    def uri(self) -> str:
        return self._srv.get_uri()

    def connect(self):
        """A new connection (one per worker thread)."""
        import psycopg
        return psycopg.connect(self._srv.get_uri(), autocommit=True)

    def run(self, sql: str, timeout_ms: int = 10000) -> Result:
        try:
            with self._conn.cursor() as cur:
                cur.execute(f"SET statement_timeout = {timeout_ms}")
                cur.execute(sql)
                if cur.description is None:
                    return Result()
                cols = [d.name for d in cur.description]
                return Result(cols, [tuple(r) for r in cur.fetchall()])
        except Exception as e:  # noqa: BLE001 - engine errors are results
            return Result(error=f"{type(e).__name__}: {_norm_error(str(e))}")

    def execute_script(self, sql: str) -> None:
        with self._conn.cursor() as cur:
            cur.execute("SET statement_timeout = 0")
            cur.execute(sql)

    def close(self):
        try:
            self._conn.close()
        except Exception:
            pass


# --------------------------------------------------------------------------- Spark
class Spark:
    """Local Spark SQL configured like a Databricks SQL warehouse (ANSI mode on)."""

    name = "spark"
    dialect = "databricks"

    def __init__(self, ansi: bool = True, cores: int = 8, memory: str = "4g"):
        # jdk4py's slim runtime lacks jdk.incubator.vector; setup_spark.py patches Spark's launcher
        # so it no longer passes --add-modules=jdk.incubator.vector.
        import jdk4py

        os.environ["JAVA_HOME"] = str(jdk4py.JAVA_HOME)
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
        from pyspark.sql import SparkSession

        self.spark = (
            SparkSession.builder.master(f"local[{cores}]")
            .appName("migraproof")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.sql.shuffle.partitions", str(cores))
            .config("spark.sql.warehouse.dir", str(ROOT / "lakehouse").replace("\\", "/"))
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.ansi.enabled", str(ansi).lower())
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.driver.memory", memory)
            .getOrCreate()
        )
        self.spark.sparkContext.setLogLevel("OFF")  # SQL errors are returned as results, not logged

    def run(self, sql: str) -> Result:
        try:
            from pyspark.sql.types import TimestampType

            df = self.spark.sql(sql)
            cols = list(df.columns)
            # PySpark returns TIMESTAMP values as naive datetimes in the *machine's* local timezone.
            # Convert back to UTC (the session timezone) so results don't depend on where this runs.
            ts_idx = [i for i, f in enumerate(df.schema.fields) if isinstance(f.dataType, TimestampType)]
            rows = []
            for r in df.collect():
                r = list(r)
                for i in ts_idx:
                    if r[i] is not None:
                        r[i] = r[i].astimezone(dt.timezone.utc).replace(tzinfo=None)
                rows.append(tuple(r))
            return Result(cols, rows)
        except Exception as e:  # noqa: BLE001
            return Result(error=f"{type(e).__name__}: {_norm_error(str(e))}")

    def close(self):
        try:
            self.spark.stop()
        except Exception:
            pass


def to_py(v):
    """Normalise engine-specific scalar types for comparison/display."""
    if isinstance(v, Decimal):
        return float(v)
    return v
