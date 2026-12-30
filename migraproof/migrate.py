"""Live warehouse migration: PostgreSQL (source) -> Spark lakehouse (target, Databricks stand-in), verified as it runs.

The run is a DAG of jobs on a durable queue (jobs.py), executed by a pool of worker threads:

    copy(table, partition) x N  ->  register(table)  ->  reconcile(table)
                                          \\->  query(q)  [needs every table q reads]  ->  counterexample(q) [only on mismatch]

  copy        Stream one key range out of PostgreSQL (COPY ... TO STDOUT), parse it with Arrow (typed, no Python
              row loop), write one Parquet file. Idempotent: a retry overwrites the same file.
  register    Expose the Parquet files to Spark (a view over the lakehouse files) and count rows.
  reconcile   Checksums without moving data: each engine hashes every row (md5 of the canonical text form),
              groups rows into 64 buckets by key and sums the hashes. Only buckets whose (count, sum) differ are
              drilled into, row by row, to name the exact missing, extra and changed rows and columns.
  query       Translate the workload query with sqlglot and run it at full scale on both engines.
  counterex.  For a query that disagrees at scale, search tiny databases for a minimal counterexample,
              explain it, and search for a verified fix.
"""
from __future__ import annotations

import io
import shutil
import threading
import time
import traceback
from pathlib import Path

import sqlglot

from .analyze import analyze
from .autofix import RULES, autofix
from .compare import compare
from .engines import PgSession
from .jobs import Store
from .present import jdb, jres
from .tpch_schema import TPCH
from .verifier import Checker, db_rows, shrink, verify
from .warehouse import KEYS, TABLES

ROOT = Path(__file__).resolve().parent.parent
LAKE = ROOT / "lakehouse" / "tpch"
WORKLOAD = ROOT / "workload"
BUCKETS = 64
PARTS = {"lineitem": 16, "orders": 8, "partsupp": 4, "part": 4, "customer": 4}

FAULTS = {
    "lost_batch": "Lost batch: 3 rows silently dropped from one lineitem partition",
    "lossy_type": "Lossy type mapping: lineitem.l_extendedprice mapped to DECIMAL(15,1), losing the cents digit",
    "worker_crash": "Worker crash: the copy of orders partition 3 dies on its first attempt",
}


def load_workload() -> list[dict]:
    qs = []
    for group in ("tpch", "legacy"):
        for f in sorted((WORKLOAD / group).glob("*.sql")):
            qs.append(dict(name=f.stem, group=group, sql=f.read_text().strip().rstrip(";")))
    return qs


def tables_of(sql: str) -> list[str]:
    tree = sqlglot.parse_one(sql, read="postgres")
    ctes = {c.alias for c in tree.find_all(sqlglot.exp.CTE)}
    return sorted({t.name for t in tree.find_all(sqlglot.exp.Table)} - ctes & set(TABLES))


def _hash_sql(table: str, engine: str, bucket: int | None = None) -> str:
    cols = [c.name for c in TPCH.tables[table]]
    key = KEYS[table][0]
    if engine == "pg":
        txt = "concat_ws('|', " + ", ".join(f"{c}::text" for c in cols) + ")"
        h = f"('x' || substr(md5({txt}), 1, 8))::bit(32)::bigint"
        src = f"tpch.{table}"
    else:
        txt = "concat_ws('|', " + ", ".join(f"CAST({c} AS STRING)" for c in cols) + ")"
        h = f"CAST(conv(substr(md5({txt}), 1, 8), 16, 10) AS BIGINT)"
        src = table
    # bucket = md5 of the key, identical in both engines; spreads sparse keys evenly over the buckets
    if engine == "pg":
        b = f"mod(('x' || substr(md5({key}::text), 1, 4))::bit(16)::int, {BUCKETS})"
    else:
        b = f"pmod(CAST(conv(substr(md5(CAST({key} AS STRING)), 1, 4), 16, 10) AS INT), {BUCKETS})"
    if bucket is None:
        return f"SELECT {b} AS b, COUNT(*) AS n, SUM({h}) AS s FROM {src} GROUP BY 1"
    keys = ", ".join(KEYS[table])
    return f"SELECT {keys}, {h} AS h FROM {src} WHERE {b} = {bucket}"


class Migration:
    def __init__(self, store: Store, pg, spark, workers: int = 6):
        self.store, self.pg, self.spark, self.workers = store, pg, spark, workers
        self.threads: list[threading.Thread] = []
        self.active: dict[str, dict] = {}  # worker -> job it is running (for the UI)
        self.lock = threading.Lock()
        self.run_id: int | None = None
        self.source_stats: dict = {}

    # ------------------------------------------------------------------ planning
    def busy(self) -> bool:
        return any(t.is_alive() for t in self.threads)

    def start(self, faults: list[str], workers: int | None = None) -> int:
        if self.busy():
            raise RuntimeError("a migration is already running")
        self.workers = workers or self.workers
        shutil.rmtree(LAKE, ignore_errors=True)
        LAKE.mkdir(parents=True, exist_ok=True)
        for t in TABLES:  # target tables are session views over the lakehouse Parquet files
            self.spark.spark.catalog.dropTempView(t)
        stats = {}
        for t in TABLES:
            k = KEYS[t][0]
            n, lo, hi = self.pg.run(f"SELECT COUNT(*), MIN({k}), MAX({k}) FROM tpch.{t}", timeout_ms=60000).rows[0]
            size = self.pg.run(f"SELECT pg_total_relation_size('tpch.{t}')").rows[0][0]
            stats[t] = dict(rows=n, lo=int(lo), hi=int(hi), bytes=size, parts=PARTS.get(t, 1))
        self.source_stats = stats
        workload = load_workload()
        cfg = dict(faults=faults, workers=self.workers, tables=stats, buckets=BUCKETS,
                   workload=[dict(name=q["name"], group=q["group"], tables=tables_of(q["sql"]), sql=q["sql"])
                             for q in workload])
        run = self.store.new_run(cfg)
        self.run_id = run
        # copy jobs: biggest tables first (longest-processing-time first keeps workers busy to the end)
        order = sorted(TABLES, key=lambda t: -stats[t]["rows"])
        for t in order:
            s = stats[t]
            step = (s["hi"] - s["lo"] + 1 + s["parts"] - 1) // s["parts"]
            parts = []
            for p in range(s["parts"]):
                lo = s["lo"] + p * step
                hi = s["hi"] + 1 if p == s["parts"] - 1 else lo + step
                key = f"copy:{t}:{p}"
                self.store.add(run, key, "copy", dict(table=t, part=p, lo=lo, hi=hi), priority=100 + s["parts"])
                parts.append(key)
            self.store.add(run, f"register:{t}", "register", dict(table=t), deps=parts, priority=90)
            self.store.add(run, f"reconcile:{t}", "reconcile", dict(table=t), deps=[f"register:{t}"], priority=50)
        for q in workload:
            deps = [f"register:{t}" for t in tables_of(q["sql"])]
            self.store.add(run, f"query:{q['name']}", "query", q, deps=deps, priority=40)
        self.store.emit(run, "run_started", faults=faults, workers=self.workers,
                        rows=sum(s["rows"] for s in stats.values()), jobs=len(self.store.jobs(run)))
        self.threads = [threading.Thread(target=self._worker, args=(run, f"w{i + 1}"), daemon=True)
                        for i in range(self.workers)]
        for th in self.threads:
            th.start()
        threading.Thread(target=self._monitor, args=(run,), daemon=True).start()
        return run

    # ------------------------------------------------------------------ execution
    def _worker(self, run: int, name: str):
        pg = PgSession(self.pg.connect(), timeout_ms=180000,
                       setup="SET search_path = tpch; SET work_mem = '128MB'; SET statement_timeout = 180000")
        cfg = self.store.run(run)["config"]
        try:
            while True:
                job = self.store.claim(run, name, lease_s=600)
                if job is None:
                    if self.store.pending(run) == 0:
                        return
                    time.sleep(0.15)
                    continue
                with self.lock:
                    self.active[name] = dict(key=job["key"], kind=job["kind"], since=time.time())
                self.store.emit(run, "job_started", key=job["key"], worker=name, attempt=job["attempts"])
                t0 = time.time()
                try:
                    res = getattr(self, f"_do_{job['kind']}")(run, pg, job, cfg)
                    res["seconds"] = round(time.time() - t0, 2)
                    self.store.complete(job["id"], res)
                    self.store.emit(run, "job_done", key=job["key"], worker=name, result=res)
                except Exception as e:  # noqa: BLE001
                    err = f"{type(e).__name__}: {e}"
                    outcome = self.store.fail(job, err)
                    self.store.emit(run, f"job_{outcome}", key=job["key"], worker=name, error=err,
                                    attempt=job["attempts"], trace=traceback.format_exc(limit=3))
                finally:
                    with self.lock:
                        self.active.pop(name, None)
        finally:
            pg.close()

    def _monitor(self, run: int):
        while any(t.is_alive() for t in self.threads):
            time.sleep(0.5)
        jobs = self.store.jobs(run)
        failed = [j["key"] for j in jobs if j["status"] in ("failed", "skipped")]
        self.store.finish_run(run, "failed" if failed else "done")
        self.store.emit(run, "run_done", status="failed" if failed else "done", failed=failed)

    # ------------------------------------------------------------------ job handlers
    def _do_copy(self, run, pg, job, cfg):
        import pyarrow as pa
        import pyarrow.csv as pcsv
        import pyarrow.compute as pc
        import pyarrow.parquet as pq

        p = job["payload"]
        t, part = p["table"], p["part"]
        cols = TPCH.tables[t]
        key = KEYS[t][0]
        faults = set(cfg["faults"])
        if "worker_crash" in faults and t == "orders" and part == 3 and job["attempts"] == 1:
            time.sleep(0.8)
            raise RuntimeError("worker process killed mid-copy (injected fault)")
        buf = io.BytesIO()
        with pg._conn.cursor() as cur:
            cur.execute("SET statement_timeout = 0")
            with cur.copy(f"COPY (SELECT * FROM tpch.{t} WHERE {key} >= {p['lo']} AND {key} < {p['hi']}) "
                          f"TO STDOUT (FORMAT csv, DELIMITER '|')") as cp:
                for chunk in cp:
                    buf.write(chunk)
        nbytes = buf.tell()
        buf.seek(0)
        types = {}
        for c in cols:
            ty = c.type.upper()
            types[c.name] = (pa.int32() if ty == "INT" else pa.int64() if ty == "BIGINT" else pa.date32()
                             if ty == "DATE" else pa.decimal128(15, 2) if ty.startswith("DECIMAL") else pa.string())
        tbl = pcsv.read_csv(buf, read_options=pcsv.ReadOptions(column_names=[c.name for c in cols]),
                            parse_options=pcsv.ParseOptions(delimiter="|"),
                            convert_options=pcsv.ConvertOptions(column_types=types, strings_can_be_null=False))
        injected = None
        if "lost_batch" in faults and t == "lineitem" and part == 5 and tbl.num_rows > 10:
            tbl = pa.concat_tables([tbl.slice(0, 1000), tbl.slice(1003)])
            injected = "dropped 3 rows"
        if "lossy_type" in faults and t == "lineitem":
            i = tbl.schema.get_field_index("l_extendedprice")
            one = pc.cast(pc.round(pc.cast(tbl.column(i), pa.float64()), 1), pa.decimal128(15, 1), safe=False)
            tbl = tbl.set_column(i, "l_extendedprice", pc.cast(one, pa.decimal128(15, 2)))
            injected = "l_extendedprice as DECIMAL(15,1)"
        out = LAKE / t
        out.mkdir(parents=True, exist_ok=True)
        pq.write_table(tbl, out / f"part-{part:03d}.parquet")  # overwrite: retries are idempotent
        return dict(rows=tbl.num_rows, bytes=nbytes, injected=injected)

    def _do_register(self, run, pg, job, cfg):
        t = job["payload"]["table"]
        # explicit file paths: listing a directory needs Hadoop's native Windows binaries (winutils)
        files = [f.resolve().as_posix() for f in sorted((LAKE / t).glob("part-*.parquet"))]
        self.spark.spark.read.parquet(*files).createOrReplaceTempView(t)
        n = self.spark.spark.sql(f"SELECT COUNT(*) FROM {t}").collect()[0][0]
        return dict(rows=n, source_rows=cfg["tables"][t]["rows"])

    def _do_reconcile(self, run, pg, job, cfg):
        t = job["payload"]["table"]
        t0 = time.time()
        src = {r[0]: (r[1], r[2]) for r in self._pg_rows(pg, _hash_sql(t, "pg"))}
        t_pg = time.time() - t0
        t1 = time.time()
        tgt = {r[0]: (r[1], r[2]) for r in self.spark.spark.sql(_hash_sql(t, "spark")).collect()}
        t_sp = time.time() - t1
        buckets = []
        for b in range(BUCKETS):
            s, g = src.get(b, (0, 0)), tgt.get(b, (0, 0))
            buckets.append("empty" if s == (0, 0) and g == (0, 0) else "ok" if s == g else "bad")
        bad = [b for b, st in enumerate(buckets) if st == "bad"]
        self.store.emit(run, "buckets", table=t, buckets=buckets)
        findings = dict(missing=0, extra=0, changed=0, columns={}, samples=[], buckets_checked=0)
        keys = KEYS[t]
        colnames = [c.name for c in TPCH.tables[t]]
        for b in bad[:6]:  # drill down: only mismatching buckets move row-level data
            findings["buckets_checked"] += 1
            s_rows = {tuple(r[:-1]): r[-1] for r in self._pg_rows(pg, _hash_sql(t, "pg", b))}
            g_rows = {tuple(r[:-1]): r[-1] for r in self.spark.spark.sql(_hash_sql(t, "spark", b)).collect()}
            missing = [k for k in s_rows if k not in g_rows]
            extra = [k for k in g_rows if k not in s_rows]
            changed = [k for k in s_rows if k in g_rows and s_rows[k] != g_rows[k]]
            findings["missing"] += len(missing)
            findings["extra"] += len(extra)
            findings["changed"] += len(changed)
            for k in missing[:3]:
                findings["samples"].append(dict(kind="missing", key=dict(zip(keys, map(int, k)))))
            if changed:
                where = " OR ".join("(" + " AND ".join(f"{c} = {int(v)}" for c, v in zip(keys, k)) + ")"
                                    for k in changed[:4])
                srows = {tuple(r[:len(keys)]): r for r in self._pg_rows(
                    pg, f"SELECT {', '.join(keys)}, * FROM tpch.{t} WHERE {where}")}
                grows = {tuple(r[:len(keys)]): r for r in self.spark.spark.sql(
                    f"SELECT {', '.join(keys)}, * FROM {t} WHERE {where}").collect()}
                for k in changed[:4]:
                    a, g = srows.get(k), grows.get(k)
                    if a is None or g is None:
                        continue
                    diffs = {c: [str(a[len(keys) + i]), str(g[len(keys) + i])] for i, c in enumerate(colnames)
                             if str(a[len(keys) + i]) != str(g[len(keys) + i])}
                    for c in diffs:
                        findings["columns"][c] = findings["columns"].get(c, 0) + 1
                    findings["samples"].append(dict(kind="changed", key=dict(zip(keys, map(int, k))), diffs=diffs))
        return dict(buckets=buckets, bad=len(bad), pg_seconds=round(t_pg, 2), spark_seconds=round(t_sp, 2),
                    rows=sum(v[0] for v in src.values()), target_rows=sum(v[0] for v in tgt.values()),
                    findings=findings)

    def _do_query(self, run, pg, job, cfg):
        q = job["payload"]
        try:
            target = sqlglot.transpile(q["sql"], read="postgres", write="databricks", pretty=True)[0]
        except Exception as e:  # noqa: BLE001
            return dict(status="untranslatable", error=str(e))
        t0 = time.time()
        rs = pg.run(q["sql"])
        t_pg = time.time() - t0
        t1 = time.time()
        rt = self.spark.run(target)
        t_sp = time.time() - t1
        try:
            info = analyze(q["sql"], TPCH)
            c = compare(rs, rt, ordered=info.ordered, order_key_idx=info.order_key_idx)
        except Exception:  # noqa: BLE001
            c = compare(rs, rt)
        status = "pass" if c.equal and c.kind != "precision" else "precision" if c.kind == "precision" else "mismatch"
        if not rs.ok and "timeout" in (rs.error or "").lower():
            status = "timeout"
        res = dict(status=status, kind=c.kind, reason=c.reason, target=target, pg_ms=round(t_pg * 1000),
                   spark_ms=round(t_sp * 1000), rows=len(rs.rows) if rs.ok else None,
                   source=jres(rs, rt, limit=12), target_out=jres(rt, rs, limit=12))
        if status == "mismatch":  # escalate: dynamic DAG expansion
            self.store.add(run, f"counterexample:{q['name']}", "counterexample",
                           dict(name=q["name"], sql=q["sql"], target=target), priority=60)
        return res

    def _do_counterexample(self, run, pg, job, cfg):
        p = job["payload"]
        ck = Checker(TPCH, pg, self.spark, p["sql"], p["target"])
        v = verify(ck, "edge", budget=80, seed=0)
        if not v.found:
            v = verify(ck, "random", budget=80, seed=1)
        if not v.found:
            return dict(found=False, tests=v.tests)
        small = shrink(ck, v.db, max_tries=150)
        c, rs, rt = ck.run(small)
        if c.equal:
            small, (c, rs, rt) = v.db, ck.run(v.db)
        f = autofix(ck, [small], fresh_budget=40)
        return dict(found=True, tests=v.tests, rows=db_rows(small), rows_before=db_rows(v.db),
                    tables=jdb(small, TPCH), source=jres(rs, rt), target_out=jres(rt, rs), reason=c.reason,
                    fix=dict(found=f.found, sql=f.sql, fresh_tests=f.fresh_tests, candidates=f.candidates_tried,
                             causes=[dict(title=RULES[r]["title"], why=RULES[r]["why"]) for r in f.rules]))

    @staticmethod
    def _pg_rows(pg, sql):
        r = pg.run(sql, timeout_ms=300000)
        if not r.ok:
            raise RuntimeError(r.error)
        return r.rows

    # ------------------------------------------------------------------ state for the UI
    def snapshot(self, run: int) -> dict:
        r = self.store.run(run)
        if r is None:
            return {}
        cfg = r["config"]
        jobs = self.store.jobs(run)
        by_key = {j["key"]: j for j in jobs}
        now = time.time()
        tables = []
        copied_rows = copied_bytes = 0
        for t in TABLES:
            s = cfg["tables"][t]
            parts = [by_key.get(f"copy:{t}:{p}") for p in range(s["parts"])]
            rows = sum((j["result"] or {}).get("rows", 0) for j in parts if j and j["status"] == "done")
            copied_rows += rows
            copied_bytes += sum((j["result"] or {}).get("bytes", 0) for j in parts if j and j["status"] == "done")
            reg, rec = by_key.get(f"register:{t}"), by_key.get(f"reconcile:{t}")
            tables.append(dict(
                name=t, rows=s["rows"], bytes=s["bytes"], copied=rows,
                parts=[dict(status=j["status"], attempts=j["attempts"], worker=j["worker"],
                            injected=(j["result"] or {}).get("injected")) for j in parts if j],
                register=reg["status"] if reg else None,
                target_rows=(reg["result"] or {}).get("rows") if reg else None,
                reconcile=rec["status"] if rec else None,
                buckets=(rec["result"] or {}).get("buckets") if rec else None,
                findings=(rec["result"] or {}).get("findings") if rec else None,
                reconcile_seconds=[(rec["result"] or {}).get("pg_seconds"), (rec["result"] or {}).get("spark_seconds")]
                if rec and rec["result"] else None))
        bad_tables = {t["name"] for t in tables if t["buckets"] and "bad" in t["buckets"]}
        queries = []
        for q in cfg["workload"]:
            j = by_key.get(f"query:{q['name']}")
            ce = by_key.get(f"counterexample:{q['name']}")
            res = j["result"] if j else None
            # Diagnosis: a translation bug has a counterexample on tiny data; a data defect does not, and the
            # query reads a table whose reconciliation failed.
            diagnosis = None
            if res and res.get("status") == "mismatch":
                if ce and ce["status"] == "done":
                    if (ce["result"] or {}).get("found"):
                        diagnosis = "translation"
                    elif set(q.get("tables", [])) & bad_tables:
                        diagnosis = "data"
                    else:
                        diagnosis = "unexplained"
                else:
                    diagnosis = "investigating"
            queries.append(dict(name=q["name"], group=q["group"], tables=q.get("tables", []), sql=q.get("sql"),
                                status=j["status"] if j else None, result=res, diagnosis=diagnosis,
                                data_tables=sorted(set(q.get("tables", [])) & bad_tables),
                                counterexample=dict(status=ce["status"], result=ce["result"]) if ce else None))
        start = r["created"]
        end = r["finished"] or now
        with self.lock:
            active = [dict(worker=w, **a) for w, a in sorted(self.active.items())] if run == self.run_id else []
        counts = {}
        for j in jobs:
            counts[j["status"]] = counts.get(j["status"], 0) + 1
        retries = sum(max(0, j["attempts"] - 1) for j in jobs)
        return dict(run=run, status=r["status"], elapsed=round(end - start, 1), faults=cfg["faults"],
                    workers=cfg["workers"], total_rows=sum(t["rows"] for t in cfg["tables"].values()),
                    copied_rows=copied_rows, copied_bytes=copied_bytes, jobs=counts, retries=retries,
                    active=active, tables=tables, queries=queries, buckets=cfg["buckets"])
