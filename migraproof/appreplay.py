"""Application-level proof: the client's application returns the same answers before and after the migration.

The "Order Insights API" below stands in for the client's application. Its endpoints were written against
PostgreSQL, and they read the same 1.76 GB TPC-H warehouse the migration moves.

    1. record   Before the migration: call every endpoint with real parameters on PostgreSQL and keep each
                response as the golden answer (golden-master / record-and-replay testing).
    2. replay   After the migration: switch the application's database to the lakehouse, send exactly the
                same requests (SQL translated by sqlglot) and compare every response with its golden answer.
                Each endpoint that differs is diagnosed: a tiny-database counterexample means the translated
                code is wrong (and a verified fix is searched for); none means the data differs, which the
                migration's reconciliation pinpoints.
    3. replay with fixes   The verified rewrites are applied to the migrated application and everything is
                replayed again.
"""
from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor

import sqlglot

from .analyze import analyze
from .autofix import RULES, apply_picks, autofix
from .compare import compare
from .engines import PgSession
from .present import jdb, jres
from .tpch_schema import TPCH
from .verifier import Checker, db_rows, shrink, verify
from .warehouse import TABLES

# --------------------------------------------------------------------------- the client's application
ENDPOINTS = [
    dict(id="order_detail", path="GET /orders/{orderkey}", title="Order detail: line items of one order",
         params=[dict(orderkey=1), dict(orderkey=7), dict(orderkey=1876004)],
         sql="""SELECT l_linenumber, p_name, l_quantity, l_extendedprice, l_discount,
       l_extendedprice * (1 - l_discount) AS net_price
FROM lineitem JOIN part ON p_partkey = l_partkey
WHERE l_orderkey = {orderkey}
ORDER BY l_linenumber"""),
    dict(id="customer_profile", path="GET /customers/{custkey}", title="Customer profile with lifetime value",
         params=[dict(custkey=1), dict(custkey=1000), dict(custkey=149999)],
         sql="""SELECT c_name, n_name AS nation, c_mktsegment, COUNT(o_orderkey) AS orders,
       SUM(o_totalprice) AS lifetime_value
FROM customer JOIN nation ON n_nationkey = c_nationkey
LEFT JOIN orders ON o_custkey = c_custkey
WHERE c_custkey = {custkey}
GROUP BY c_name, n_name, c_mktsegment"""),
    dict(id="customer_orders", path="GET /customers/{custkey}/orders", title="A customer's 10 most recent orders",
         params=[dict(custkey=1), dict(custkey=1000)],
         sql="""SELECT o_orderkey, o_orderdate, o_orderstatus, o_totalprice
FROM orders
WHERE o_custkey = {custkey}
ORDER BY o_orderdate DESC, o_orderkey
LIMIT 10"""),
    dict(id="monthly_revenue", path="GET /revenue/monthly?year={year}", title="Revenue by month for a year",
         params=[dict(year=1995), dict(year=1997)],
         sql="""SELECT EXTRACT(MONTH FROM o_orderdate) AS month, COUNT(*) AS orders, SUM(o_totalprice) AS revenue
FROM orders
WHERE o_orderdate >= DATE '{year}-01-01' AND o_orderdate <= DATE '{year}-12-31'
GROUP BY 1
ORDER BY 1"""),
    dict(id="weekday_orders", path="GET /orders/by-weekday?year={year}", title="Order volume by day of week",
         params=[dict(year=1994), dict(year=1996)],
         sql="""SELECT EXTRACT(DOW FROM o_orderdate) AS weekday, COUNT(*) AS orders
FROM orders
WHERE o_orderdate >= DATE '{year}-01-01' AND o_orderdate <= DATE '{year}-12-31'
GROUP BY 1
ORDER BY 1"""),
    dict(id="fulfilment_rate", path="GET /kpis/fulfilment?year={year}", title="Percent of orders fulfilled, by priority",
         params=[dict(year=1994), dict(year=1995)],
         sql="""SELECT o_orderpriority,
       SUM(CASE WHEN o_orderstatus = 'F' THEN 1 ELSE 0 END) * 100 / COUNT(*) AS pct_fulfilled
FROM orders
WHERE o_orderdate >= DATE '{year}-01-01' AND o_orderdate <= DATE '{year}-12-31'
GROUP BY o_orderpriority
ORDER BY o_orderpriority"""),
    dict(id="shipping_transit", path="GET /shipping/transit?mode={mode}", title="Fastest and slowest delivery for a ship mode",
         params=[dict(mode="AIR"), dict(mode="TRUCK")],
         sql="""SELECT l_shipmode, MIN(l_receiptdate - l_shipdate) AS fastest_days,
       MAX(l_receiptdate - l_shipdate) AS slowest_days
FROM lineitem
WHERE l_shipmode = '{mode}'
GROUP BY l_shipmode"""),
    dict(id="brand_catalog", path="GET /catalog/brands?mfgr={mfgr}", title="Brands of a manufacturer, average part size",
         params=[dict(mfgr="Manufacturer#1"), dict(mfgr="Manufacturer#3")],
         sql="""SELECT p_brand, COUNT(*) AS parts, SUM(p_size) / COUNT(*) AS avg_size
FROM part
WHERE p_mfgr = '{mfgr}'
GROUP BY p_brand
ORDER BY p_brand"""),
    dict(id="part_stock", path="GET /parts/{partkey}/stock", title="Suppliers holding a part, cheapest first",
         params=[dict(partkey=1), dict(partkey=500)],
         sql="""SELECT s_name, ps_availqty, ps_supplycost
FROM partsupp JOIN supplier ON s_suppkey = ps_suppkey
WHERE ps_partkey = {partkey}
ORDER BY ps_supplycost, s_name"""),
    dict(id="top_suppliers", path="GET /suppliers/top?nation={nation}", title="Top 5 suppliers of a nation by revenue",
         params=[dict(nation="GERMANY"), dict(nation="JAPAN")],
         sql="""SELECT s_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue
FROM lineitem
JOIN supplier ON s_suppkey = l_suppkey
JOIN nation ON n_nationkey = s_nationkey
WHERE n_name = '{nation}'
GROUP BY s_name
ORDER BY revenue DESC
LIMIT 5"""),
]
BY_ID = {e["id"]: e for e in ENDPOINTS}


def _sql(ep: dict, params: dict) -> str:
    return ep["sql"].format(**params)


def _path(ep: dict, params: dict) -> str:
    return ep["path"].format(**params)


def _tables(sql: str) -> list[str]:
    return sorted({t.name for t in sqlglot.parse_one(sql, read="postgres").find_all(sqlglot.exp.Table)} & set(TABLES))


def requests() -> list[dict]:
    return [dict(n=i, endpoint=ep["id"], path=_path(ep, p), params=p)
            for i, (ep, p) in enumerate((ep, p) for ep in ENDPOINTS for p in ep["params"])]


# --------------------------------------------------------------------------- record / replay engine
class AppReplay:
    def __init__(self, pg, spark, migration, lake):
        self.pg, self.spark, self.migration, self.lake = pg, spark, migration, lake
        self.lock = threading.Lock()
        self.thread: threading.Thread | None = None
        self.golden: dict[int, object] = {}  # request n -> PostgreSQL Result (kept raw for exact comparison)
        self.fixes: dict[str, dict] = {}     # endpoint id -> verified fix (rule sites + explanation)
        self.state = dict(phase="idle", step=None, recorded=None, replays=[], requests=requests(), busy=False,
                          message=None, progress=None)

    # ---- helpers
    def busy(self) -> bool:
        return bool(self.thread and self.thread.is_alive())

    def snapshot(self) -> dict:
        with self.lock:
            s = dict(self.state)
            s["replays"] = list(s["replays"])
        s["busy"] = self.busy()
        s["fixes"] = {k: dict(rules=v["rules"], causes=v["causes"]) for k, v in self.fixes.items()}
        return s

    def _set(self, **kw):
        with self.lock:
            self.state.update(kw)

    def _start(self, fn, *a):
        if self.busy():
            raise RuntimeError("busy")
        if self.migration.busy():
            raise RuntimeError("a migration is running; wait for it to finish")
        self.thread = threading.Thread(target=self._guard, args=(fn, *a), daemon=True)
        self.thread.start()

    def _guard(self, fn, *a):
        try:
            fn(*a)
        except Exception as e:  # noqa: BLE001
            self._set(message=f"{type(e).__name__}: {e}", progress=None)

    def _session(self):
        return PgSession(self.pg.connect(), timeout_ms=180000,
                         setup="SET search_path = tpch; SET work_mem = '128MB'")

    def _ensure_lake(self) -> dict:
        """Point the application's 'lakehouse' connection at the migrated Parquet files."""
        missing = [t for t in TABLES if not list((self.lake / t).glob("part-*.parquet"))]
        if missing:
            raise RuntimeError(f"the lakehouse has no data for {missing}: run a migration first")
        for t in TABLES:
            files = [f.resolve().as_posix() for f in sorted((self.lake / t).glob("part-*.parquet"))]
            self.spark.spark.read.parquet(*files).createOrReplaceTempView(t)
        latest = self.migration.store.latest_run()
        info = dict(run=None, faults=[], bad_tables=[])
        if latest:
            snap = self.migration.snapshot(latest)
            info = dict(run=latest, faults=snap.get("faults", []),
                        bad_tables=[t["name"] for t in snap.get("tables", []) if t["buckets"] and "bad" in t["buckets"]])
        return info

    # ---- 1. record on PostgreSQL
    def record(self):
        self._start(self._record)

    def _record(self):
        reqs = requests()
        self._set(phase="recording", progress=dict(done=0, total=len(reqs)), message=None)
        out = [None] * len(reqs)
        golden = {}
        t0 = time.time()

        def one(r, sess):
            ep = BY_ID[r["endpoint"]]
            sql = _sql(ep, r["params"])
            t = time.time()
            res = sess.run(sql)
            ms = round((time.time() - t) * 1000)
            golden[r["n"]] = res
            out[r["n"]] = dict(r, sql=sql, ms=ms, rows=len(res.rows) if res.ok else None,
                               response=jres(res, res, limit=12), error=res.error)
            with self.lock:
                self.state["progress"]["done"] += 1

        sessions = [self._session() for _ in range(4)]
        try:
            with ThreadPoolExecutor(4) as ex:
                futs = [ex.submit(one, r, sessions[i % 4]) for i, r in enumerate(reqs)]
                for f in futs:
                    f.result()
        finally:
            for s in sessions:
                s.close()
        self.golden = golden
        self.fixes = {}
        self._set(phase="recorded", progress=None, replays=[],
                  recorded=dict(at=time.time(), seconds=round(time.time() - t0, 1), requests=out))

    # ---- 2/3. replay on the lakehouse
    def replay(self, with_fixes: bool):
        if not self.golden:
            raise RuntimeError("record the application on PostgreSQL first")
        self._start(self._replay, with_fixes)

    def _translate(self, ep: dict, params: dict, with_fixes: bool) -> tuple[str, bool]:
        target = sqlglot.transpile(_sql(ep, params), read="postgres", write="databricks", pretty=True)[0]
        fix = self.fixes.get(ep["id"]) if with_fixes else None
        if fix:
            return apply_picks(target, fix["picks"]), True
        return target, False

    def _replay(self, with_fixes: bool):
        reqs = requests()
        label = "replay with verified fixes" if with_fixes else "replay as translated"
        self._set(phase="replaying", progress=dict(done=0, total=len(reqs)), message=None)
        lake = self._ensure_lake()
        t0 = time.time()
        results = []
        for r in reqs:
            ep = BY_ID[r["endpoint"]]
            target, fixed = self._translate(ep, r["params"], with_fixes)
            t = time.time()
            rt = self.spark.run(target)
            ms = round((time.time() - t) * 1000)
            rs = self.golden[r["n"]]
            info = analyze(_sql(ep, r["params"]), TPCH)
            c = compare(rs, rt, ordered=info.ordered, order_key_idx=info.order_key_idx)
            status = "identical" if c.equal else "differs"
            results.append(dict(r, target=target, fixed=fixed, ms=ms, status=status, kind=c.kind, reason=c.reason,
                                golden=jres(rs, rt, limit=12), response=jres(rt, rs, limit=12)))
            with self.lock:
                self.state["progress"]["done"] += 1
        rep = dict(n=len(self.state["replays"]) + 1, label=label, with_fixes=with_fixes, at=time.time(),
                   seconds=round(time.time() - t0, 1), lake=lake, results=results, diagnoses={})
        with self.lock:
            self.state["replays"].append(rep)
            self.state["phase"] = "diagnosing"
        self._diagnose(rep)
        self._set(phase="replayed", progress=None)

    # ---- diagnosis: translation bug (counterexample + verified fix) or data difference
    def _diagnose(self, rep: dict):
        failing = {}
        for res in rep["results"]:
            if res["status"] == "differs":
                failing.setdefault(res["endpoint"], res)
        self._set(progress=dict(done=0, total=len(failing)))
        for eid, res in failing.items():
            ep = BY_ID[eid]
            src = _sql(ep, res["params"])
            d = dict(endpoint=eid, status="running")
            rep["diagnoses"][eid] = d
            ck = Checker(TPCH, self.pg, self.spark, src, res["target"])
            v = verify(ck, "edge", budget=80, seed=0)
            if not v.found:
                v = verify(ck, "random", budget=80, seed=1)
            tables = _tables(src)
            if v.found:
                small = shrink(ck, v.db, max_tries=150)
                c, rs, rt = ck.run(small)
                if c.equal:
                    small, (c, rs, rt) = v.db, ck.run(v.db)
                f = autofix(ck, [small], fresh_budget=40)
                d.update(status="done", cause="translation", tests=v.tests, rows=db_rows(small),
                         tables=jdb(small, TPCH), source=jres(rs, rt), target_out=jres(rt, rs), reason=c.reason,
                         fix=dict(found=f.found, sql=f.sql, fresh_tests=f.fresh_tests,
                                  causes=[dict(title=RULES[x]["title"], why=RULES[x]["why"]) for x in f.rules]))
                if f.found:
                    self.fixes[eid] = dict(picks=f.picks, rules=f.rules,
                                           causes=[RULES[x]["title"] for x in f.rules])
            else:
                bad = sorted(set(tables) & set(rep["lake"]["bad_tables"]))
                d.update(status="done", cause="data" if bad else "unexplained", tests=v.tests, data_tables=bad,
                         reads=tables)
            with self.lock:
                self.state["progress"]["done"] += 1


def endpoint_catalog() -> list[dict]:
    return [dict(id=e["id"], path=e["path"], title=e["title"], sql=e["sql"], tables=_tables(_sql(e, e["params"][0])),
                 params=e["params"]) for e in ENDPOINTS]
