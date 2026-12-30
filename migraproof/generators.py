"""Test-database generators.

Every generator returns {table: [row tuples]} that satisfies the schema's
constraints (NOT NULL, unique primary keys), so any mismatch it exposes is a
real bug, not an impossible database.

Strategies compared in the experiment:
  sample  - the status quo: one realistic "client data" snapshot (what data
            reconciliation tools compare on)
  random  - small random tables, 20% NULLs
  edge    - small tables built from the query's own constants, NULLs, zeros,
            ties, case/space variants and join keys (all tricks mixed)
  bandit  - same tricks, but a Thompson-sampling bandit picks one trick family
            ("arm") per test and learns which arms find bugs
"""
from __future__ import annotations

import datetime as dt
import random
import string
from decimal import Decimal

from .analyze import QueryInfo
from .schema import Column, Schema

FK = {("orders", "cust_id"): ("customers", "cust_id"), ("payments", "order_id"): ("orders", "order_id")}
ORDER = ["customers", "orders", "payments"]  # parents before children

ARMS = ["mix", "nulls", "boundaries", "ties", "zeros_signs", "strings", "empty", "random"]

BASE_DATE = dt.date(2026, 1, 15)


def _base(col: Column) -> str:
    return col.type.split("(")[0].upper()


def _rand_value(col: Column, rng: random.Random):
    t = _base(col)
    if col.domain and rng.random() < 0.85:
        return rng.choice(col.domain)
    if t in ("INT", "BIGINT", "SMALLINT", "INTEGER"):
        return rng.randint(-3, 30)
    if t == "DECIMAL":
        return Decimal(rng.randint(-500, 50000)) / 100
    if t in ("DOUBLE", "FLOAT"):
        return round(rng.uniform(-50, 500), 3)
    if t == "DATE":
        return BASE_DATE + dt.timedelta(days=rng.randint(-400, 400))
    if t == "BOOLEAN":
        return rng.random() < 0.5
    return "".join(rng.choice(string.ascii_lowercase) for _ in range(rng.randint(1, 6)))


def _shift(v, d: int):
    if isinstance(v, bool):
        return v
    if isinstance(v, int):
        return v + d
    if isinstance(v, float):
        return v + d
    if isinstance(v, Decimal):
        return v + d
    if isinstance(v, dt.date):
        return v + dt.timedelta(days=d)
    return v


def _coerce(v, col: Column):
    """Make a harvested constant fit the column type (or return None if it can't)."""
    t = _base(col)
    try:
        if t in ("INT", "BIGINT", "SMALLINT"):
            if isinstance(v, (int, float, Decimal)) and not isinstance(v, bool):
                return int(v)
            return None
        if t == "DECIMAL":
            if isinstance(v, (int, float, Decimal)) and not isinstance(v, bool):
                return Decimal(str(round(float(v), 2)))
            return None
        if t == "DATE":
            if isinstance(v, dt.date):
                return v
            if isinstance(v, str):
                return dt.date.fromisoformat(v[:10])
            return None
        if t == "VARCHAR":
            return v if isinstance(v, str) else None
    except (ValueError, TypeError):
        return None
    return v


class Gen:
    def __init__(self, schema: Schema, info: QueryInfo, seed: int = 0):
        self.schema, self.info = schema, info
        self.rng = random.Random(seed)

    # ------------------------------------------------------------- pools
    def _pool(self, table: str, col: Column, arm: str) -> list:
        rng, info = self.rng, self.info
        consts = [c for c in (_coerce(v, col) for v in info.constants.get(col.name, ())) if c is not None]
        pool: list = []
        if arm in ("boundaries", "mix"):
            for c in consts:
                pool += [_shift(c, -1), c, c, _shift(c, 1)]
        if arm in ("zeros_signs", "mix"):
            t = _base(col)
            if t in ("INT", "BIGINT", "DECIMAL", "DOUBLE"):
                # zeros, signs, odd numbers (integer division), half-way values (rounding mode) and
                # round numbers (1, 10, 100) that turn ratios like x / y * 100 into exact half-way cases
                z = [0, 0, -1, 1, 7, -7, 2] if t in ("INT", "BIGINT") else [Decimal("0"), Decimal("0.5"), Decimal("-2.5"),
                                                                  Decimal("2.5"), Decimal("0.05"), Decimal("1"),
                                                                  Decimal("10"), Decimal("100")]
                pool += z * (3 if col.name in info.denominators else 1)
        if arm in ("strings", "mix") and _base(col) == "VARCHAR":
            base = [c for c in consts if isinstance(c, str)] or list(col.domain) or ["a"]
            for s in base:
                s2 = s.replace("%", "").replace("_", "")
                pool += [s2, s2.upper(), s2.capitalize(), s2 + " ", "", s2 + "x"]
            if consts:  # the other side of `col = 'const'`: real values that fail the comparison
                pool += [d for d in col.domain if d not in consts] * 2
        if arm in ("ties", "mix"):
            v = consts[0] if consts else _rand_value(col, rng)
            pool += [v] * 4
        if not pool or arm == "random":
            pool += [_rand_value(col, rng) for _ in range(4)]
        if arm == "nulls" and col.nullable:
            pool += [None] * max(2, len(pool))
        return pool

    def _null_rate(self, col: Column, arm: str) -> float:
        if not col.nullable:
            return 0.0
        return {"nulls": 0.5, "mix": 0.3, "random": 0.2}.get(arm, 0.1)

    # ------------------------------------------------------------- tables
    def make(self, arm: str = "mix") -> dict[str, list[tuple]]:
        rng = self.rng
        db: dict[str, list[tuple]] = {}
        for table in (self.schema.order or ORDER):
            if table not in self.info.tables:
                continue
            cols = self.schema.tables[table]
            if arm == "empty" and rng.random() < 0.5:
                db[table] = []
                continue
            n = rng.choice([1, 2, 2, 3, 3, 4]) if arm != "ties" else rng.choice([2, 3, 4])
            if self.info.limit is not None and arm in ("mix", "ties") and rng.random() < 0.6:
                n = self.info.limit + rng.randint(1, 3)  # a LIMIT only bites when there are more rows than it
            rows, pks = [], set()
            for i in range(n):
                row = []
                for col in cols:
                    if col.pk:
                        v = i + 1 if rng.random() < 0.7 else rng.randint(1, 9)
                        while v in pks:
                            v += 1
                        pks.add(v)
                        row.append(v)
                        continue
                    parent = (self.schema.fks or FK).get((table, col.name))
                    if parent and parent[0] in db and db[parent[0]] and rng.random() < 0.8:
                        pidx = [c.name for c in self.schema.tables[parent[0]]].index(parent[1])
                        row.append(rng.choice(db[parent[0]])[pidx])
                        continue
                    if rng.random() < self._null_rate(col, arm):
                        row.append(None)
                        continue
                    row.append(rng.choice(self._pool(table, col, arm)))
                rows.append(tuple(row))
            db[table] = rows
        return db


# ----------------------------------------------------------------- strategies
def sample_db(schema: Schema, seed: int = 7) -> dict[str, list[tuple]]:
    """A realistic 'client snapshot': clean keys, plausible values, few NULLs, no zero quantities."""
    rng = random.Random(seed)
    cust, orders, pays = [], [], []
    for i in range(1, 61):
        cust.append((i, f"cust_{i:03d}", rng.choice(["retail", "smb", "enterprise"]),
                     rng.choice(["north", "south", "east", "west"]) if rng.random() > 0.03 else None,
                     dt.date(2023, 1, 1) + dt.timedelta(days=rng.randint(0, 1000)),
                     Decimal(rng.choice([5000, 10000, 25000, 50000])) if rng.random() > 0.1 else None))
    for i in range(1, 301):
        orders.append((i, rng.randint(1, 60), dt.date(2025, 1, 1) + dt.timedelta(days=rng.randint(0, 600)),
                       rng.choices(["open", "shipped", "returned", "cancelled"], [2, 10, 1, 1])[0],
                       Decimal(rng.randint(500, 200000)) / 100,
                       Decimal(rng.choice([5, 10, 15])) if rng.random() < 0.3 else None,
                       rng.randint(1, 12)))
    pid = 1
    for o in orders:
        if o[3] in ("shipped", "returned") or rng.random() < 0.3:
            pays.append((pid, o[0], o[2] + dt.timedelta(days=rng.randint(0, 20)) if rng.random() > 0.05 else None,
                         rng.choice(["card", "ach", "wire", "check"]), o[4]))
            pid += 1
    return {"customers": cust, "orders": orders, "payments": pays}


class Bandit:
    """Thompson sampling over generator arms. Reward = the test exposed a difference."""

    def __init__(self, arms=ARMS, seed: int = 0):
        self.arms = list(arms)
        self.s = {a: 1.0 for a in self.arms}
        self.f = {a: 1.0 for a in self.arms}
        self.rng = random.Random(seed)

    def pick(self) -> str:
        return max(self.arms, key=lambda a: self.rng.betavariate(self.s[a], self.f[a]))

    def update(self, arm: str, reward: bool):
        if reward:
            self.s[arm] += 1
        else:
            self.f[arm] += 0.25  # failures are cheap evidence; most tests find nothing

    def stats(self) -> dict:
        return {a: round(self.s[a] / (self.s[a] + self.f[a]), 3) for a in self.arms}
