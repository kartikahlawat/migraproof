"""MigraProof API + web app.

    python server.py            # http://localhost:8765

POST /api/verify takes a source query (PostgreSQL) and its translation (Databricks SQL), searches for a
small database on which they disagree, shrinks it, explains the cause and searches for a verified fix.
The TypeScript front end (web/) is served from web/dist.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import sys
import threading
import time
from collections import Counter
from contextlib import asynccontextmanager
from decimal import Decimal
from pathlib import Path
from statistics import mean

ROOT = Path(__file__).resolve().parent
os.chdir(ROOT)
sys.path.insert(0, str(ROOT))

import sqlglot  # noqa: E402
import uvicorn  # noqa: E402
from fastapi import FastAPI  # noqa: E402
from fastapi.responses import FileResponse, JSONResponse  # noqa: E402
from fastapi.staticfiles import StaticFiles  # noqa: E402
from pydantic import BaseModel, Field  # noqa: E402

from migraproof.autofix import RULES, autofix  # noqa: E402
from migraproof.bench import QUERIES  # noqa: E402
from migraproof.compare import _row  # noqa: E402
from migraproof.engines import Result  # noqa: E402
from migraproof.generators import Bandit, sample_db  # noqa: E402
from migraproof.inline import inline  # noqa: E402
from migraproof.schema import RETAIL  # noqa: E402
from migraproof.verifier import Checker, db_rows, shrink, verify  # noqa: E402

RES = ROOT / "results"
DIST = ROOT / "web" / "dist"
ENG: dict = {}
LOCK = threading.Lock()
KIND_TEXT = {
    "rows": "The two engines return different values for the same input.",
    "order": "Same rows, but in a different order where the query's ORDER BY fixes the order.",
    "shape": "The two queries return a different number of columns.",
    "error_mismatch": "One engine raised an error on this input and the other did not.",
}


def _start_engines():
    from migraproof.engines import Postgres, Spark
    ENG["pg"] = Postgres()
    ENG["spark"] = Spark()
    ENG["spark"].run("SELECT 1")
    from migraproof.jobs import Store
    from migraproof.migrate import Migration
    ENG["migration"] = Migration(Store(RES / "jobs.db"), ENG["pg"], ENG["spark"], workers=6)
    from migraproof.appreplay import AppReplay
    from migraproof.migrate import LAKE
    ENG["app"] = AppReplay(ENG["pg"], ENG["spark"], ENG["migration"], LAKE)
    ENG["ready"] = True


@asynccontextmanager
async def lifespan(_app):
    threading.Thread(target=_start_engines, daemon=True).start()
    yield
    if "pg" in ENG:
        ENG["pg"].close()


app = FastAPI(title="MigraProof", lifespan=lifespan)


# ------------------------------------------------------------------ helpers
def jv(v):
    if v is None:
        return None
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, Decimal):
        return format(v.normalize(), "f") if v == v.to_integral() else format(v, "f")
    if isinstance(v, float):
        return format(v, ".12g")
    if isinstance(v, dt.timedelta):
        return f"INTERVAL {v.days} DAYS" if not v.seconds else str(v)
    if isinstance(v, (dt.datetime, dt.date)):
        return v.isoformat(sep=" ") if isinstance(v, dt.datetime) else v.isoformat()
    return str(v)


def jdb(db: dict) -> list:
    return [dict(name=t, columns=[dict(name=c.name, type=c.type, pk=c.pk, nullable=c.nullable)
                                  for c in RETAIL.tables[t]],
                 rows=[[jv(v) for v in r] for r in rows]) for t, rows in db.items()]


def jres(r: Result, other: Result) -> dict:
    """Result rows plus which of them have no match in the other engine's output (bag difference)."""
    unmatched = []
    if r.ok and other.ok:
        pool = Counter(_row(x) for x in other.rows)
        for i, x in enumerate(r.rows):
            k = _row(x)
            if pool[k]:
                pool[k] -= 1
            else:
                unmatched.append(i)
    return dict(columns=r.columns, rows=[[jv(v) for v in x] for x in r.rows], error=r.error, unmatched=unmatched)


def clean(s):
    """Python repr of result rows -> SQL-looking values, for display."""
    import re
    if not s:
        return s
    s = re.sub(r"Decimal\('([^']*)'\)", r"\1", s)
    s = re.sub(r"datetime\.timedelta\(days=(-?\d+)\)", r"INTERVAL \1 DAYS", s)
    s = re.sub(r"datetime\.date\((\d+), (\d+), (\d+)\)", lambda m: "%s-%02d-%02d" % (m[1], int(m[2]), int(m[3])), s)
    return s.replace("None", "NULL")


def need_engines():
    if not ENG.get("ready"):
        return JSONResponse({"error": "Engines are still starting (about 10 seconds). Try again shortly."},
                            status_code=503)
    return None


# ------------------------------------------------------------------ API
class TranslateIn(BaseModel):
    source: str


class VerifyIn(BaseModel):
    source: str
    target: str
    strategy: str = Field("edge", pattern="^(edge|bandit|random|sample)$")
    budget: int = Field(40, ge=1, le=300)
    fix: bool = True


@app.get("/api/health")
def health():
    return {"ready": bool(ENG.get("ready"))}


@app.get("/api/schema")
def schema():
    return [dict(name=t, columns=[dict(name=c.name, type=c.type, pk=c.pk, nullable=c.nullable) for c in cols])
            for t, cols in RETAIL.tables.items()]


@app.get("/api/examples")
def examples():
    bugs = set()
    if (RES / "phase_a_real_bugs.json").exists():
        bugs = {x["query"] for x in json.loads((RES / "phase_a_real_bugs.json").read_text()) if x["bug"]}
    items = [dict(id=k, sql=sqlglot.transpile(v, read="postgres", write="postgres", pretty=True)[0], known_bug=k in bugs)
             for k, v in QUERIES.items()]
    return sorted(items, key=lambda x: not x["known_bug"])


@app.post("/api/translate")
def translate(body: TranslateIn):
    try:
        return {"target": sqlglot.transpile(body.source, read="postgres", write="databricks", pretty=True)[0]}
    except Exception as e:  # noqa: BLE001
        return JSONResponse({"error": f"sqlglot could not parse the query: {e}"}, status_code=400)


@app.post("/api/verify")
def verify_api(body: VerifyIn):
    if (resp := need_engines()) is not None:
        return resp
    with LOCK:
        pg, sp = ENG["pg"], ENG["spark"]
        try:
            ck = Checker(RETAIL, pg, sp, body.source, body.target)
        except Exception as e:  # noqa: BLE001
            return JSONResponse({"error": f"Could not analyse the source query: {e}"}, status_code=400)
        probe = sample_db(RETAIL)
        probe = {k: v for k, v in probe.items() if k in ck.info.tables}
        first = pg.run(inline(body.source, probe, RETAIL, "postgres"))
        if not first.ok:
            return JSONResponse({"error": f"The source query fails on PostgreSQL: {first.error}"}, status_code=400)

        t0 = time.time()
        v = verify(ck, body.strategy, budget=body.budget, seed=0,
                   bandit=Bandit() if body.strategy == "bandit" else None)
        t_search = time.time() - t0
        out = dict(source=body.source, target=body.target, tables=sorted(ck.info.tables),
                   search=dict(strategy=body.strategy, budget=body.budget, tests=v.tests, arm=v.arm,
                               seconds=round(t_search, 2), trace=v.trace),
                   precision=ck.precision_example)
        if not v.found:
            out["status"] = "no_difference"
            return out

        t1 = time.time()
        small = shrink(ck, v.db, max_tries=150)
        c, rs, rt = ck.run(small)
        if c.equal:  # shrinking should preserve the failure; fall back to the original if it did not
            small, (c, rs, rt) = v.db, ck.run(v.db)
        t_shrink = time.time() - t1
        out.update(status="refuted", kind=c.kind, kind_text=KIND_TEXT.get(c.kind, c.reason), reason=c.reason,
                   counterexample=dict(tables=jdb(small), rows=db_rows(small), rows_before=db_rows(v.db)),
                   outputs=dict(source=jres(rs, rt), target=jres(rt, rs)),
                   ran=dict(postgres=inline(body.source, small, RETAIL, "postgres"),
                            databricks=inline(body.target, small, RETAIL, "databricks")))
        out["search"]["shrink_seconds"] = round(t_shrink, 2)

        if body.fix:
            t2 = time.time()
            f = autofix(ck, [small])
            out["fix"] = dict(found=f.found, sql=f.sql, regression_checks=f.regression_checks,
                              fresh_tests=f.fresh_tests, candidates_tried=f.candidates_tried,
                              rejected=[dict(change=a, reason=b) for a, b in f.rejected],
                              causes=[dict(id=r, title=RULES[r]["title"], why=RULES[r]["why"]) for r in f.rules],
                              seconds=round(time.time() - t2, 2))
        return out


@app.get("/api/benchmark")
def benchmark():
    out: dict = {}
    if (RES / "phase_a_real_bugs.json").exists():
        a = json.loads((RES / "phase_a_real_bugs.json").read_text())
        out["real"] = dict(queries=len(a), bugs=[dict(query=x["query"], translation=x["translation"],
                                                       rows=x.get("rows"), source_out=clean(x.get("source_out")),
                                                       target_out=clean(x.get("target_out")),
                                                       caught_by=x.get("caught_by"))
                                                  for x in a if x["bug"]],
                           precision=[x["query"] for x in a if x.get("precision_warning")])
    if (RES / "summary.json").exists():
        s = json.loads((RES / "summary.json").read_text())
        out["mutants"] = dict(total=s["mutants"], detectable=s["killed_by_any"], strategies=s["strategies"],
                              by_op=s["by_op"])
    if (RES / "phase_c_mutants.json").exists():
        rows = json.loads((RES / "phase_c_mutants.json").read_text())
        curve = {}
        for strat in ("random", "edge", "bandit"):
            curve[strat] = [round(100 * mean(mean(1.0 if (t["found"] and t["tests"] <= k) else 0.0 for t in r[strat])
                                             for r in rows), 1) for k in range(1, 31)]
        curve["sample"] = round(100 * mean(1.0 if r["sample"]["found"] else 0.0 for r in rows), 1)
        out["curve"] = curve
    if (RES / "probe.json").exists():
        out["probe"] = [dict(p, postgres=clean(p["postgres"]), spark=clean(p["spark"]))
                        for p in json.loads((RES / "probe.json").read_text())]
    return out


# ------------------------------------------------------------------ live migration
class MigrationIn(BaseModel):
    faults: list[str] = []
    workers: int = Field(6, ge=1, le=12)


@app.get("/api/migration/info")
def migration_info():
    if (resp := need_engines()) is not None:
        return resp
    from migraproof.migrate import FAULTS, load_workload, tables_of
    from migraproof.warehouse import TABLES
    if "source" not in ENG:
        with LOCK:
            src = {}
            for t in TABLES:
                n = ENG["pg"].run(f"SELECT COUNT(*) FROM tpch.{t}")
                b = ENG["pg"].run(f"SELECT pg_total_relation_size('tpch.{t}')")
                cols = ENG["pg"].run(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='tpch' "
                                     f"AND table_name='{t}'")
                if not n.ok:
                    return JSONResponse({"error": "The source warehouse is not loaded. Run: python -m migraproof.warehouse --sf 1"},
                                        status_code=400)
                src[t] = dict(rows=int(n.rows[0][0]), bytes=int(b.rows[0][0]), columns=int(cols.rows[0][0]))
            ENG["source"] = src
    wl = [dict(name=q["name"], group=q["group"], sql=q["sql"], tables=tables_of(q["sql"])) for q in load_workload()]
    m = ENG["migration"]
    return dict(source=ENG["source"], faults=FAULTS, workload=wl, running=m.busy(), latest=m.store.latest_run())


@app.post("/api/migrations")
def start_migration(body: MigrationIn):
    if (resp := need_engines()) is not None:
        return resp
    m = ENG["migration"]
    if m.busy():
        return JSONResponse({"error": "A migration is already running."}, status_code=409)
    from migraproof.migrate import FAULTS
    bad = [f for f in body.faults if f not in FAULTS]
    if bad:
        return JSONResponse({"error": f"Unknown faults: {bad}"}, status_code=400)
    return {"run": m.start(body.faults, workers=body.workers)}


@app.get("/api/migrations/{run}")
def migration_state(run: int):
    if (resp := need_engines()) is not None:
        return resp
    snap = ENG["migration"].snapshot(run)
    return snap or JSONResponse({"error": "no such run"}, status_code=404)


@app.get("/api/migrations/{run}/stream")
async def migration_stream(run: int):
    """Server-Sent Events: a state snapshot plus new log events, twice a second, until the run ends."""
    import asyncio

    from fastapi.responses import StreamingResponse

    async def gen():
        m = ENG["migration"]
        last = 0
        while True:
            snap = await asyncio.to_thread(m.snapshot, run)
            evs = await asyncio.to_thread(m.store.events, run, last, 200)
            if evs:
                last = evs[-1]["id"]
            yield f"data: {json.dumps(dict(state=snap, events=evs), default=str)}\n\n"
            if snap.get("status") != "running" and not evs:
                break
            await asyncio.sleep(0.5)

    return StreamingResponse(gen(), media_type="text/event-stream", headers={"Cache-Control": "no-cache"})


# ------------------------------------------------------------------ application record / replay
class ReplayIn(BaseModel):
    with_fixes: bool = False


@app.get("/api/app")
def app_info():
    if (resp := need_engines()) is not None:
        return resp
    from migraproof.appreplay import endpoint_catalog
    return dict(endpoints=endpoint_catalog(), state=ENG["app"].snapshot())


@app.get("/api/app/state")
def app_state():
    if (resp := need_engines()) is not None:
        return resp
    return ENG["app"].snapshot()


@app.post("/api/app/record")
def app_record():
    if (resp := need_engines()) is not None:
        return resp
    try:
        ENG["app"].record()
    except RuntimeError as e:
        return JSONResponse({"error": str(e)}, status_code=409)
    return {"ok": True}


@app.post("/api/app/replay")
def app_replay(body: ReplayIn):
    if (resp := need_engines()) is not None:
        return resp
    try:
        ENG["app"].replay(body.with_fixes)
    except RuntimeError as e:
        return JSONResponse({"error": str(e)}, status_code=409)
    return {"ok": True}


# ------------------------------------------------------------------ web app
if DIST.exists():
    app.mount("/assets", StaticFiles(directory=DIST / "assets"), name="assets")

    @app.get("/{path:path}")
    def spa(path: str):
        f = DIST / path
        return FileResponse(f if path and f.is_file() else DIST / "index.html")


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=int(os.environ.get("PORT", "8765")), log_level="warning")
