"""Counterexample search + shrinking: the core of MigraProof.

verify() runs the source query on PostgreSQL and the translated query on Spark
over generated test databases until they disagree (a counterexample) or the
test budget runs out. shrink() then minimises the counterexample with greedy
delta-debugging: drop rows, then simplify values, keeping each step that still
shows the difference.
"""
from __future__ import annotations

import datetime as dt
import time
from dataclasses import dataclass, field
from decimal import Decimal

from .analyze import QueryInfo, analyze
from .compare import Comparison, compare
from .engines import Result
from .generators import ARMS, Bandit, Gen, sample_db
from .inline import inline
from .schema import Schema


@dataclass
class Verdict:
    found: bool
    tests: int
    strategy: str
    db: dict | None = None
    comparison: Comparison | None = None
    source: Result | None = None
    target: Result | None = None
    arm: str | None = None
    seconds: float = 0.0
    shrunk_rows: int | None = None
    trace: list = field(default_factory=list)


class Checker:
    def __init__(self, schema: Schema, pg, spark, source_sql: str, target_sql: str, info: QueryInfo | None = None):
        self.schema, self.pg, self.spark = schema, pg, spark
        self.source_sql, self.target_sql = source_sql, target_sql
        self.info = info or analyze(source_sql, schema)
        self.calls = 0
        self._src_cache: dict = {}
        self.precision_example = None  # first (source, target) pair that differed only in precision

    def run(self, db: dict, target_sql: str | None = None):
        key = repr(sorted(db.items()))
        if key not in self._src_cache:
            self._src_cache[key] = self.pg.run(inline(self.source_sql, db, self.schema, "postgres"))
        rs = self._src_cache[key]
        rt = self.spark.run(inline(target_sql or self.target_sql, db, self.schema, "databricks"))
        self.calls += 1
        c = compare(rs, rt, ordered=self.info.ordered, order_key_idx=self.info.order_key_idx)
        if c.kind == "precision" and self.precision_example is None:
            self.precision_example = (rs.short(3), rt.short(3))
        return c, rs, rt


def verify(checker: Checker, strategy: str, budget: int = 30, seed: int = 0, bandit: Bandit | None = None,
           target_sql: str | None = None) -> Verdict:
    t0 = time.time()
    if strategy == "sample":
        db = sample_db(checker.schema)
        db = {k: v for k, v in db.items() if k in checker.info.tables}
        c, rs, rt = checker.run(db, target_sql)
        return Verdict(not c.equal, 1, strategy, db if not c.equal else None, c, rs, rt, seconds=time.time() - t0)
    gen = Gen(checker.schema, checker.info, seed=seed)
    trace: list = []
    for i in range(1, budget + 1):
        if strategy == "random":
            arm = "random"
        elif strategy == "edge":
            arm = "mix"
        elif strategy == "bandit":
            arm = bandit.pick()
        else:
            raise ValueError(strategy)
        db = gen.make(arm)
        c, rs, rt = checker.run(db, target_sql)
        trace.append(dict(test=i, arm=arm, rows=db_rows(db), outcome=c.kind))
        if bandit is not None:
            bandit.update(arm, not c.equal)
        if not c.equal:
            return Verdict(True, i, strategy, db, c, rs, rt, arm=arm, seconds=time.time() - t0, trace=trace)
    return Verdict(False, budget, strategy, seconds=time.time() - t0, trace=trace)


# ------------------------------------------------------------------ shrinking
def _simpler(v):
    if v is None:
        return []
    if isinstance(v, bool):
        return [None]
    if isinstance(v, int):
        return [None, 0, 1] if v not in (0, 1) else [None]
    if isinstance(v, Decimal):
        return [None, Decimal("0"), Decimal("1")] if v not in (0, 1) else [None]
    if isinstance(v, dt.date):
        return [None]
    if isinstance(v, str):
        return [None, "a"] if v != "a" else [None]
    return [None]


def shrink(checker: Checker, db: dict, target_sql: str | None = None, max_tries: int = 80) -> dict:
    """Greedy delta-debugging. Keeps constraints: never nulls a NOT NULL column or a PK."""
    tries = 0

    def still_fails(candidate):
        nonlocal tries
        tries += 1
        c, _, _ = checker.run(candidate, target_sql)
        return not c.equal

    cur = {t: list(rows) for t, rows in db.items()}
    changed = True
    while changed and tries < max_tries:
        changed = False
        for t in list(cur):  # 1) drop rows: ddmin-style, big chunks first, down to single rows
            chunk = max(1, len(cur[t]) // 2)
            while chunk >= 1 and tries < max_tries:
                i, removed = 0, False
                while i < len(cur[t]) and tries < max_tries:
                    cand = {k: list(v) for k, v in cur.items()}
                    del cand[t][i:i + chunk]
                    if still_fails(cand):
                        cur, changed, removed = cand, True, True
                    else:
                        i += chunk
                if not removed:
                    chunk //= 2
        for t in list(cur):  # 2) simplify values
            cols = checker.schema.tables[t]
            for ri in range(len(cur[t])):
                for ci, col in enumerate(cols):
                    if col.pk:
                        continue
                    for nv in _simpler(cur[t][ri][ci]):
                        if nv is None and not col.nullable:
                            continue
                        if tries >= max_tries:
                            break
                        cand = {k: list(v) for k, v in cur.items()}
                        row = list(cand[t][ri])
                        row[ci] = nv
                        cand[t][ri] = tuple(row)
                        if still_fails(cand):
                            cur, changed = cand, True
                            break
    return cur


def db_rows(db: dict) -> int:
    return sum(len(v) for v in db.values())
