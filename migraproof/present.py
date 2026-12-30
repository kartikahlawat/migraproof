"""JSON-friendly rendering of values, test databases and results (shared by the API and the migration engine)."""
from __future__ import annotations

import datetime as dt
from collections import Counter
from decimal import Decimal

from .compare import _row
from .engines import Result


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


def jdb(db: dict, schema) -> list:
    return [dict(name=t, columns=[dict(name=c.name, type=c.type, pk=c.pk, nullable=c.nullable)
                                  for c in schema.tables[t]],
                 rows=[[jv(v) for v in r] for r in rows]) for t, rows in db.items()]


def jres(r: Result, other: Result, limit: int | None = None) -> dict:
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
    rows = r.rows
    if limit is not None and len(rows) > limit:  # keep the differing rows visible when truncating
        keep = sorted(set(unmatched[:limit]) | set(range(min(limit, len(rows)))))[:limit]
        rows = [rows[i] for i in keep]
        unmatched = [keep.index(i) for i in unmatched if i in keep]
    return dict(columns=r.columns, rows=[[jv(v) for v in x] for x in rows], error=r.error, unmatched=unmatched,
                total_rows=len(r.rows))
