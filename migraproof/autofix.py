"""Verified repair without an LLM: try dialect rewrite rules on the translation, keep one only if it
passes every counterexample found so far plus a fresh edge-case search.

The rules come from the dialect probe (migraproof/probe.py): the semantic differences sqlglot leaves in
place when it translates PostgreSQL to Databricks SQL. The verifier, not the rule, decides whether a
rewrite is correct, so a rule applied at the wrong site is simply rejected.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from itertools import combinations

import sqlglot
from sqlglot import exp

from .verifier import Checker, verify

RULES = {
    "int_division": dict(
        title="Integer division",
        why="PostgreSQL divides two integers as an integer (7 / 2 = 3). In Databricks, `/` always returns a "
            "fractional result (3.5). The integer-division operator is `DIV`.",
        match=lambda n: isinstance(n, exp.Div),
        rewrite=lambda n: exp.IntDiv(this=n.this.copy(), expression=n.expression.copy()),
    ),
    "day_of_week": dict(
        title="Day-of-week numbering",
        why="EXTRACT(DOW ...) numbers Sunday as 0 in PostgreSQL. Databricks' DAYOFWEEK numbers Sunday as 1, "
            "so every weekday shifts by one.",
        match=lambda n: isinstance(n, exp.DayOfWeek),
        rewrite=lambda n: exp.Paren(this=exp.Sub(
            this=exp.Anonymous(this="DAYOFWEEK", expressions=[n.this.copy()]),
            expression=exp.Literal.number(1))),
    ),
    "date_difference": dict(
        title="Date subtraction",
        why="date - date returns a whole number of days in PostgreSQL but an INTERVAL in Databricks. "
            "DATEDIFF(end, start) returns the day count.",
        match=lambda n: isinstance(n, exp.Sub),
        rewrite=lambda n: exp.Anonymous(this="DATEDIFF", expressions=[n.this.copy(), n.expression.copy()]),
    ),
    "substring_start": dict(
        title="SUBSTRING starting at position 0 or below",
        why="PostgreSQL counts positions before 1 as part of the length: SUBSTRING(s FROM 0 FOR 6) returns 5 "
            "characters. Databricks treats start 0 as 1 and returns 6. Rewrite to start 1 with the shorter length.",
        match=lambda n: (isinstance(n, exp.Substring) and isinstance(n.args.get("start"), exp.Literal)
                         and isinstance(n.args.get("length"), exp.Literal)
                         and int(n.args["start"].this) <= 0),
        rewrite=lambda n: exp.Substring(this=n.this.copy(), start=exp.Literal.number(1),
                                        length=exp.Literal.number(int(n.args["length"].this)
                                                                  + int(n.args["start"].this) - 1)),
    ),
}


@dataclass
class Fix:
    found: bool
    sql: str | None = None
    rules: list = field(default_factory=list)
    picks: list = field(default_factory=list)  # (rule, site index): re-applicable to the same query shape
    regression_checks: int = 0
    fresh_tests: int = 0
    candidates_tried: int = 0
    rejected: list = field(default_factory=list)  # (description, reason)


def _sites(tree):
    out = []
    for rid, rule in RULES.items():
        for i, node in enumerate(n for n in tree.walk() if rule["match"](n)):
            out.append((rid, i))
    return out


def apply_picks(target_sql: str, picks) -> str:
    return _apply(target_sql, picks)


def _apply(target_sql: str, picks) -> str:
    tree = sqlglot.parse_one(target_sql, read="databricks")
    by_rule: dict = {}
    for rid, i in picks:
        by_rule.setdefault(rid, set()).add(i)
    for rid, idxs in by_rule.items():
        rule = RULES[rid]
        nodes = [n for n in tree.walk() if rule["match"](n)]
        for i in sorted(idxs, reverse=True):
            nodes[i].replace(rule["rewrite"](nodes[i]))
    return tree.sql(dialect="databricks", pretty=True)


def autofix(checker: Checker, counterexamples: list, fresh_budget: int = 40, max_candidates: int = 24) -> Fix:
    try:
        tree = sqlglot.parse_one(checker.target_sql, read="databricks")
    except Exception:
        return Fix(False)
    sites = _sites(tree)
    cands = [list(c) for k in (1, 2, 3) for c in combinations(sites, k)]
    fix = Fix(False)
    for picks in cands[:max_candidates]:
        fix.candidates_tried += 1
        try:
            sql = _apply(checker.target_sql, picks)
        except Exception:
            continue
        label = ", ".join(RULES[r]["title"].lower() for r, _ in picks)
        bad = next((i for i, db in enumerate(counterexamples) if not checker.run(db, sql)[0].equal), None)
        if bad is not None:
            fix.rejected.append((label, f"still fails counterexample #{bad + 1}"))
            continue
        v = verify(checker, "edge", budget=fresh_budget, seed=101, target_sql=sql)
        if v.found:
            counterexamples.append(v.db)
            fix.rejected.append((label, f"new counterexample after {v.tests} fresh tests"))
            continue
        fix.found, fix.sql = True, sql
        fix.rules = sorted({r for r, _ in picks})
        fix.picks = picks
        fix.regression_checks, fix.fresh_tests = len(counterexamples), fresh_budget
        return fix
    return fix
