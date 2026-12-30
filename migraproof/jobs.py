"""Durable job queue with dependencies (a small DAG scheduler) on SQLite.

Why SQLite: one file, ACID transactions, survives a crash of the orchestrator. The same design maps
onto Postgres (SELECT ... FOR UPDATE SKIP LOCKED) or a broker plus a state table in production.

Semantics
  * claim() is atomic (BEGIN IMMEDIATE): a job goes to exactly one worker.
  * A job is claimable only when every job it depends on is done (DAG ordering).
  * Workers hold a lease. If a worker dies, the lease expires and the job is claimable again:
    at-least-once execution, so every handler is written to be idempotent (overwrite, never append).
  * Failures retry with exponential backoff up to max_attempts, then the job is marked failed and
    everything downstream of it is skipped.
  * Every state change appends to an events table: the UI streams it, and a run can be replayed.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (id INTEGER PRIMARY KEY, created REAL, config TEXT, status TEXT, finished REAL);
CREATE TABLE IF NOT EXISTS jobs (
  id INTEGER PRIMARY KEY, run_id INTEGER, key TEXT, kind TEXT, payload TEXT, deps TEXT,
  status TEXT DEFAULT 'queued', priority INTEGER DEFAULT 0, attempts INTEGER DEFAULT 0, max_attempts INTEGER DEFAULT 3,
  not_before REAL DEFAULT 0, lease_until REAL, worker TEXT, result TEXT, error TEXT,
  created REAL, started REAL, finished REAL, UNIQUE(run_id, key));
CREATE INDEX IF NOT EXISTS jobs_claim ON jobs(run_id, status, priority);
CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY, run_id INTEGER, ts REAL, type TEXT, data TEXT);
CREATE INDEX IF NOT EXISTS events_run ON events(run_id, id);
"""


class Store:
    def __init__(self, path: Path):
        self.path = str(path)
        self._local = threading.local()
        with self._db() as db:
            db.executescript(SCHEMA)

    def _db(self) -> sqlite3.Connection:
        c = getattr(self._local, "c", None)
        if c is None:
            c = sqlite3.connect(self.path, timeout=30, isolation_level=None, check_same_thread=False)
            c.execute("PRAGMA journal_mode=WAL")
            c.execute("PRAGMA synchronous=NORMAL")
            c.row_factory = sqlite3.Row
            self._local.c = c
        return c

    # ---------------------------------------------------------------- runs
    def new_run(self, config: dict) -> int:
        cur = self._db().execute("INSERT INTO runs(created, config, status) VALUES (?, ?, 'running')",
                                 (time.time(), json.dumps(config)))
        return cur.lastrowid

    def finish_run(self, run_id: int, status: str):
        self._db().execute("UPDATE runs SET status=?, finished=? WHERE id=?", (status, time.time(), run_id))

    def run(self, run_id: int) -> dict | None:
        r = self._db().execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
        return dict(r) | {"config": json.loads(r["config"])} if r else None

    def latest_run(self) -> int | None:
        r = self._db().execute("SELECT MAX(id) FROM runs").fetchone()
        return r[0]

    # ---------------------------------------------------------------- jobs
    def add(self, run_id: int, key: str, kind: str, payload: dict, deps: list[str] = (), priority: int = 0,
            max_attempts: int = 3) -> bool:
        cur = self._db().execute(
            "INSERT OR IGNORE INTO jobs(run_id, key, kind, payload, deps, priority, max_attempts, created) "
            "VALUES (?,?,?,?,?,?,?,?)",
            (run_id, key, kind, json.dumps(payload), json.dumps(list(deps)), priority, max_attempts, time.time()))
        return cur.rowcount == 1  # idempotent enqueue

    def claim(self, run_id: int, worker: str, lease_s: float = 120) -> dict | None:
        db = self._db()
        now = time.time()
        db.execute("BEGIN IMMEDIATE")
        try:
            done = {r[0] for r in db.execute("SELECT key FROM jobs WHERE run_id=? AND status='done'", (run_id,))}
            rows = db.execute(
                "SELECT * FROM jobs WHERE run_id=? AND not_before<=? AND "
                "(status='queued' OR (status='running' AND lease_until<?)) ORDER BY priority DESC, id",
                (run_id, now, now)).fetchall()
            for r in rows:
                if all(d in done for d in json.loads(r["deps"])):
                    db.execute("UPDATE jobs SET status='running', worker=?, lease_until=?, attempts=attempts+1, "
                               "started=? WHERE id=?", (worker, now + lease_s, now, r["id"]))
                    db.execute("COMMIT")
                    return dict(r) | {"payload": json.loads(r["payload"]), "attempts": r["attempts"] + 1}
            db.execute("COMMIT")
            return None
        except Exception:
            db.execute("ROLLBACK")
            raise

    def heartbeat(self, job_id: int, lease_s: float = 120):
        self._db().execute("UPDATE jobs SET lease_until=? WHERE id=?", (time.time() + lease_s, job_id))

    def complete(self, job_id: int, result: dict):
        self._db().execute("UPDATE jobs SET status='done', result=?, finished=?, lease_until=NULL WHERE id=?",
                           (json.dumps(result, default=str), time.time(), job_id))

    def fail(self, job: dict, error: str) -> str:
        """Retry with exponential backoff, or fail permanently and skip everything downstream."""
        db = self._db()
        if job["attempts"] < job["max_attempts"]:
            db.execute("UPDATE jobs SET status='queued', error=?, not_before=?, lease_until=NULL WHERE id=?",
                       (error, time.time() + 0.5 * 2 ** job["attempts"], job["id"]))
            return "retry"
        db.execute("UPDATE jobs SET status='failed', error=?, finished=? WHERE id=?", (error, time.time(), job["id"]))
        self._skip_downstream(job["run_id"], job["key"])
        return "failed"

    def _skip_downstream(self, run_id: int, key: str):
        db = self._db()
        frontier = {key}
        while frontier:
            nxt = set()
            for r in db.execute("SELECT key, deps FROM jobs WHERE run_id=? AND status='queued'", (run_id,)):
                if frontier & set(json.loads(r["deps"])):
                    nxt.add(r["key"])
            for k in nxt:
                db.execute("UPDATE jobs SET status='skipped', finished=? WHERE run_id=? AND key=?",
                           (time.time(), run_id, k))
            frontier = nxt

    def jobs(self, run_id: int) -> list[dict]:
        out = []
        for r in self._db().execute("SELECT * FROM jobs WHERE run_id=? ORDER BY id", (run_id,)):
            d = dict(r)
            d["payload"] = json.loads(d["payload"])
            d["result"] = json.loads(d["result"]) if d["result"] else None
            d["deps"] = json.loads(d["deps"])
            out.append(d)
        return out

    def pending(self, run_id: int) -> int:
        return self._db().execute("SELECT COUNT(*) FROM jobs WHERE run_id=? AND status IN ('queued','running')",
                                  (run_id,)).fetchone()[0]

    # ---------------------------------------------------------------- events
    def emit(self, run_id: int, type_: str, **data):
        self._db().execute("INSERT INTO events(run_id, ts, type, data) VALUES (?,?,?,?)",
                           (run_id, time.time(), type_, json.dumps(data, default=str)))

    def events(self, run_id: int, after: int = 0, limit: int = 500) -> list[dict]:
        return [dict(id=r["id"], ts=r["ts"], type=r["type"], data=json.loads(r["data"]))
                for r in self._db().execute("SELECT * FROM events WHERE run_id=? AND id>? ORDER BY id LIMIT ?",
                                            (run_id, after, limit))]
