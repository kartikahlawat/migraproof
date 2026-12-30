"""Plant known semantic bugs into a (correct) target-dialect translation.

Each operator models a mistake that human or LLM translators really make. One
mutant = one operator applied at one site, so every mutant has exactly one known
bug, which gives the experiment its ground truth.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

import sqlglot
from sqlglot import exp


@dataclass
class Mutant:
    query_id: str
    op: str
    site: int
    sql: str


def _is_lit(e):
    return isinstance(e, exp.Literal) or (isinstance(e, exp.Neg) and isinstance(e.this, exp.Literal))


# operator name -> (predicate selecting candidate nodes, transform returning replacement node)
def _flip_nulls(n: exp.Ordered):
    m = n.copy()
    m.set("nulls_first", not bool(n.args.get("nulls_first")))
    return m


def _div_swap(n):
    if isinstance(n, exp.IntDiv):
        return exp.Div(this=n.this.copy(), expression=n.expression.copy())
    return exp.IntDiv(this=n.this.copy(), expression=n.expression.copy())


def _cast_int_div_drop(n: exp.Cast):
    return n.this.copy()  # CAST(a / b AS INT) -> a / b


def _not_in_filter_nulls(n: exp.In):
    m = n.copy()
    sub = m.args.get("query")
    inner = sub.this if isinstance(sub, exp.Subquery) else sub
    if isinstance(inner, exp.Select) and inner.selects:
        col = inner.selects[0].unalias().copy()
        inner.where(exp.Not(this=exp.Is(this=col, expression=exp.Null())), copy=False)
    return m


def _boundary(n):
    swap = {exp.GT: exp.GTE, exp.GTE: exp.GT, exp.LT: exp.LTE, exp.LTE: exp.LT}
    return swap[type(n)](this=n.this.copy(), expression=n.expression.copy())


def _left_to_inner(n: exp.Join):
    m = n.copy()
    m.set("side", None)
    return m


def _union_all(n: exp.Union):
    m = n.copy()
    m.set("distinct", False)
    return m


def _drop_distinct(n: exp.Count):
    m = n.copy()
    d = m.this
    if isinstance(d, exp.Distinct) and d.expressions:
        m.set("this", d.expressions[0].copy())
    return m


def _avg_to_sum_count(n: exp.Avg):
    return exp.Div(this=exp.Sum(this=n.this.copy()), expression=exp.Count(this=exp.Star()))


def _rank_rownum(n: exp.Window):
    m = n.copy()
    f = m.this
    if isinstance(f, exp.RowNumber):
        m.set("this", exp.Anonymous(this="RANK"))
    else:
        m.set("this", exp.RowNumber())
    return m


def _between_exclusive(n: exp.Between):
    return exp.paren(exp.and_(exp.GTE(this=n.this.copy(), expression=n.args["low"].copy()),
                              exp.LT(this=n.this.copy(), expression=n.args["high"].copy())), copy=False)


def _concat_ws(n):
    parts = []

    def flat(e):
        if isinstance(e, (exp.DPipe, exp.Concat)) and not isinstance(e, exp.ConcatWs):
            kids = [e.this, e.expression] if isinstance(e, exp.DPipe) else list(e.expressions)
            for k in kids:
                flat(k)
        else:
            parts.append(e.copy())
    flat(n)
    return exp.Anonymous(this="CONCAT_WS", expressions=[exp.Literal.string("")] + parts)


def _drop_tiebreaker(n: exp.Order):
    m = n.copy()
    m.set("expressions", m.expressions[:-1])
    return m


def _trim_eq(n: exp.EQ):
    col = n.this if isinstance(n.this, exp.Column) else n.expression
    other = n.expression if col is n.this else n.this
    return exp.EQ(this=exp.Trim(this=col.copy()), expression=other.copy())


OPERATORS: dict[str, tuple[Callable[[exp.Expression], bool], Callable]] = {
    "between_exclusive_end": (lambda n: isinstance(n, exp.Between), _between_exclusive),
    "drop_nullif_guard": (lambda n: isinstance(n, exp.Nullif), lambda n: n.this.copy()),
    "is_null_to_eq_null": (lambda n: isinstance(n, exp.Is) and isinstance(n.expression, exp.Null),
                           lambda n: exp.EQ(this=n.this.copy(), expression=exp.Null())),
    "concat_to_concat_ws": (lambda n: isinstance(n, (exp.DPipe, exp.Concat)) and not isinstance(n, exp.ConcatWs)
                            and not isinstance(n.parent, (exp.DPipe, exp.Concat)), _concat_ws),
    "drop_order_tiebreaker": (lambda n: isinstance(n, exp.Order) and len(n.expressions) > 1
                              and n.parent is not None and n.parent.args.get("limit") is not None, _drop_tiebreaker),
    "drop_upper": (lambda n: isinstance(n, exp.Upper), lambda n: n.this.copy()),
    "trim_string_compare": (lambda n: isinstance(n, exp.EQ) and (
        (isinstance(n.this, exp.Column) and isinstance(n.expression, exp.Literal) and n.expression.is_string)),
        _trim_eq),
    "flip_null_order": (lambda n: isinstance(n, exp.Ordered), _flip_nulls),
    "int_div_swap": (lambda n: isinstance(n, (exp.Div, exp.IntDiv)), _div_swap),
    "drop_int_cast": (lambda n: isinstance(n, exp.Cast) and isinstance(n.this, (exp.Div, exp.Paren))
                      and n.to.is_type("int", "bigint"), _cast_int_div_drop),
    "not_in_filters_nulls": (lambda n: isinstance(n, exp.In) and n.args.get("query") is not None
                             and isinstance(n.parent, exp.Not), _not_in_filter_nulls),
    "count_col_to_star": (lambda n: isinstance(n, exp.Count) and isinstance(n.this, exp.Column),
                          lambda n: exp.Count(this=exp.Star())),
    "join_eq_to_nullsafe": (lambda n: isinstance(n, exp.EQ) and isinstance(n.this, exp.Column)
                            and isinstance(n.expression, exp.Column) and n.find_ancestor(exp.Join) is not None,
                            lambda n: exp.NullSafeEQ(this=n.this.copy(), expression=n.expression.copy())),
    "boundary_off_by_one": (lambda n: isinstance(n, (exp.GT, exp.GTE, exp.LT, exp.LTE))
                            and (_is_lit(n.expression) or _is_lit(n.this)), _boundary),
    "round_half_even": (lambda n: isinstance(n, exp.Round),
                        lambda n: exp.Anonymous(this="BROUND", expressions=[a.copy() for a in
                                                                           [n.this, n.args.get("decimals")] if a])),
    "drop_coalesce": (lambda n: isinstance(n, exp.Coalesce), lambda n: n.this.copy()),
    "left_to_inner_join": (lambda n: isinstance(n, exp.Join) and (n.side or "").upper() == "LEFT", _left_to_inner),
    "union_to_union_all": (lambda n: isinstance(n, exp.Union) and n.args.get("distinct") is not False, _union_all),
    "drop_count_distinct": (lambda n: isinstance(n, exp.Count) and isinstance(n.this, exp.Distinct), _drop_distinct),
    "avg_to_sum_over_count": (lambda n: isinstance(n, exp.Avg), _avg_to_sum_count),
    "rank_vs_row_number": (lambda n: isinstance(n, exp.Window) and isinstance(n.this, exp.RowNumber)
                           or (isinstance(n, exp.Window) and n.this.sql().upper().startswith("RANK")), _rank_rownum),
    "like_to_ilike": (lambda n: isinstance(n, exp.Like), lambda n: exp.ILike(this=n.this.copy(),
                                                                             expression=n.expression.copy())),
}


def mutate(query_id: str, sql: str, dialect: str = "databricks") -> list[Mutant]:
    tree = sqlglot.parse_one(sql, read=dialect)
    out: list[Mutant] = []
    for op, (pred, tf) in OPERATORS.items():
        sites = [n for n in tree.walk() if pred(n)]
        for k in range(len(sites)):
            t2 = tree.copy()
            target = [n for n in t2.walk() if pred(n)][k]
            try:
                repl = tf(target)
                if target is t2:
                    t2 = repl
                else:
                    target.replace(repl)
                msql = t2.sql(dialect=dialect)
            except Exception:  # noqa: BLE001 - operator not applicable at this site
                continue
            if msql != tree.sql(dialect=dialect):
                out.append(Mutant(query_id, op, k, msql))
    return out
