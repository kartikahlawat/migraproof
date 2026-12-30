"""Inline a tiny test database into a query as CTEs, for any dialect.

Instead of creating tables (slow DDL, needs write access), every table the query
reads is shadowed by a CTE of literal rows:

    WITH orders AS (SELECT CAST(1 AS INT) AS order_id, ... UNION ALL SELECT ...)
    <original query>

Each value is CAST to its declared column type, so NULLs and literals are typed
identically on both engines. An empty table becomes `... WHERE 1 = 0`.
Existing CTEs in the query are kept and placed after the table CTEs.
"""
from __future__ import annotations

import datetime as dt
from decimal import Decimal

import sqlglot
from sqlglot import exp

from .schema import Schema

_TYPE_CACHE: dict[tuple[str, str], str] = {}


def _type_sql(t: str, dialect: str) -> str:
    key = (t, dialect)
    if key not in _TYPE_CACHE:
        _TYPE_CACHE[key] = exp.DataType.build(t).sql(dialect=dialect)
    return _TYPE_CACHE[key]


# The source warehouse uses byte-order ("C") collation, as most legacy warehouses do and as Spark does.
# Test literals carry it explicitly, so tiny test tables sort exactly like the real source tables.
PG_COLLATE = ' COLLATE "C"'


def _lit(v, t: str, dialect: str) -> str:
    if dialect == "postgres" and t.upper().startswith(("VARCHAR", "TEXT", "CHAR")):
        return _lit_raw(v, t, dialect) + PG_COLLATE
    return _lit_raw(v, t, dialect)


def _lit_raw(v, t: str, dialect: str) -> str:
    ts = _type_sql(t, dialect)
    if v is None:
        return f"CAST(NULL AS {ts})"
    if isinstance(v, bool):
        return f"CAST({'TRUE' if v else 'FALSE'} AS {ts})"
    if isinstance(v, (int, float, Decimal)):
        return f"CAST({v!r} AS {ts})" if not isinstance(v, Decimal) else f"CAST({v} AS {ts})"
    if isinstance(v, (dt.date, dt.datetime)):
        return f"CAST('{v.isoformat()}' AS {ts})"
    s = str(v).replace("'", "''")
    if dialect in ("databricks", "spark"):
        s = s.replace("\\", "\\\\")
    return f"CAST('{s}' AS {ts})"


def table_cte_sql(table: str, rows: list[tuple], schema: Schema, dialect: str) -> str:
    cols = schema.tables[table]
    if not rows:
        sel = ", ".join(f"{_lit(None, c.type, dialect)} AS {c.name}" for c in cols)
        return f"SELECT {sel} WHERE 1 = 0"
    # One VALUES list = one in-memory relation (a UNION ALL of N SELECTs makes Spark plan N partitions).
    vals = ", ".join("(" + ", ".join(_lit(v, c.type, dialect) for v, c in zip(r, cols)) + ")" for r in rows)
    names = ", ".join(c.name for c in cols)
    if dialect in ("databricks", "spark"):
        return f"SELECT * FROM VALUES {vals} AS t({names})"
    return f"SELECT * FROM (VALUES {vals}) AS t({names})"


def inline(sql: str, db: dict[str, list[tuple]], schema: Schema, dialect: str) -> str:
    """Return `sql` (written in `dialect`) with every table in `db` shadowed by a literal CTE."""
    q = sqlglot.parse_one(sql, read=dialect)
    used = {t.name.lower() for t in q.find_all(exp.Table)}
    new_ctes = []
    for table in schema.tables:
        if table in used:
            cte_q = sqlglot.parse_one(table_cte_sql(table, db.get(table, []), schema, dialect), read=dialect)
            new_ctes.append(exp.CTE(this=cte_q, alias=exp.TableAlias(this=exp.to_identifier(table))))
    key = "with_" if "with_" in type(q).arg_types else "with"
    existing = q.args.get(key)
    old = list(existing.expressions) if existing else []
    recursive = bool(existing and existing.args.get("recursive"))
    q.set(key, exp.With(expressions=new_ctes + old, recursive=recursive))
    return q.sql(dialect=dialect)
