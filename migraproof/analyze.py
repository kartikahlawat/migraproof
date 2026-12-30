"""Static analysis of a source query: what data would be likely to break it?

From the AST we harvest:
  * tables read, and columns used per table
  * constants compared against each column (boundary seeds: c-1, c, c+1)
  * columns used as denominators (zero seeds)
  * join keys (shared values across tables, NULL keys)
  * ORDER BY output positions (for tie-aware comparison) and LIMIT presence
"""
from __future__ import annotations

import datetime as dt
from collections import defaultdict
from dataclasses import dataclass, field

import sqlglot
from sqlglot import exp

from .schema import Schema

_CMP = (exp.EQ, exp.NEQ, exp.GT, exp.GTE, exp.LT, exp.LTE, exp.Like, exp.ILike)


@dataclass
class QueryInfo:
    tables: list[str] = field(default_factory=list)
    columns: dict[str, set] = field(default_factory=lambda: defaultdict(set))
    constants: dict[str, set] = field(default_factory=lambda: defaultdict(set))  # col name -> literals
    denominators: set = field(default_factory=set)
    join_pairs: list[tuple[str, str]] = field(default_factory=list)
    order_key_idx: list[int] | None = None
    ordered: bool = False
    has_limit: bool = False
    limit: int | None = None


def _literal_value(e: exp.Expression):
    if isinstance(e, exp.Literal):
        if e.is_string:
            return e.this
        try:
            return int(e.this)
        except ValueError:
            return float(e.this)
    if isinstance(e, exp.Neg) and isinstance(e.this, exp.Literal) and not e.this.is_string:
        v = _literal_value(e.this)
        return -v if v is not None else None
    if isinstance(e, exp.Cast) and isinstance(e.this, exp.Literal) and e.this.is_string:
        to = e.to.this
        if to in (exp.DataType.Type.DATE,):
            try:
                return dt.date.fromisoformat(e.this.this)
            except ValueError:
                return None
    # DATE 'yyyy-mm-dd' parses as a TsOrDsToDate / Cast / Date depending on dialect
    if isinstance(e, (exp.Date, exp.TsOrDsToDate, exp.StrToDate)) and isinstance(e.this, exp.Literal):
        try:
            return dt.date.fromisoformat(e.this.this)
        except ValueError:
            return None
    return None


def analyze(sql: str, schema: Schema, dialect: str = "postgres") -> QueryInfo:
    q = sqlglot.parse_one(sql, read=dialect)
    info = QueryInfo()
    info.tables = sorted({t.name.lower() for t in q.find_all(exp.Table)} & set(schema.tables))
    known_cols = {c.name for cols in schema.tables.values() for c in cols}

    for col in q.find_all(exp.Column):
        if col.name in known_cols:
            for t, _c in schema.find_column(col.name):
                if t in info.tables:
                    info.columns[t].add(col.name)

    for node in q.find_all(*_CMP, exp.Between, exp.In):
        cols = [c for c in node.find_all(exp.Column) if c.name in known_cols]
        lits = []
        for e in node.walk():
            v = _literal_value(e)
            if v is not None:
                lits.append(v)
        for c in cols:
            info.constants[c.name].update(lits)
        if isinstance(node, exp.EQ) and isinstance(node.this, exp.Column) and isinstance(node.expression, exp.Column):
            info.join_pairs.append((node.this.name, node.expression.name))

    for d in q.find_all(exp.Div, exp.IntDiv, exp.Mod):
        for c in d.expression.find_all(exp.Column):
            info.denominators.add(c.name)
    # NULLIF(x, 0) style guards also hint at zero
    for n in q.find_all(exp.Nullif):
        for c in n.this.find_all(exp.Column):
            info.denominators.add(c.name)

    # top-level ORDER BY -> output positions, for tie-aware comparison
    top = q
    while isinstance(top, exp.Subquery):
        top = top.this
    order = top.args.get("order")
    info.has_limit = top.args.get("limit") is not None
    if info.has_limit:
        lim = top.args["limit"].expression
        info.limit = int(lim.this) if isinstance(lim, exp.Literal) and not lim.is_string else None
    if order is not None:
        info.ordered = True
        outs = top.selects if isinstance(top, exp.Select) else []
        names = [s.alias_or_name for s in outs]
        idx = []
        for o in order.expressions:
            key = o.this
            if isinstance(key, exp.Literal) and not key.is_string:
                idx.append(int(key.this) - 1)
                continue
            kname = key.alias_or_name if isinstance(key, (exp.Column, exp.Alias)) else None
            match = [i for i, s in enumerate(outs) if s == key or s.unalias() == key or (kname and names[i] == kname)]
            if not match:
                idx = None  # ordering by something not in the output: fall back to strict order
                break
            idx.append(match[0])
        info.order_key_idx = idx
    return info
