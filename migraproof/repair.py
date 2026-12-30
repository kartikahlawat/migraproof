"""Counterexample-guided repair with Claude.

Loop (max 3 rounds):
  1. Give Claude the source SQL, the current translation, the minimal
     counterexample database and both engines' outputs.
  2. Take its corrected Databricks SQL.
  3. Re-run EVERY counterexample found so far (a regression suite), then a fresh
     search. Accept only if nothing disagrees.

Credentials: `ant auth login` (or set ANTHROPIC_API_KEY).
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field

import anthropic

from .verifier import Checker, shrink, verify

MODEL = "claude-opus-5-5"

SYSTEM = """You are a senior data engineer migrating SQL from PostgreSQL to Databricks SQL (Spark SQL, ANSI mode on).
You get a PostgreSQL query, its current Databricks translation, and a tiny test database on which the two
return different results. Fix the Databricks query so it returns exactly what PostgreSQL returns on every
possible input, not just this one. Watch for: integer division, NULL ordering defaults, NULL semantics,
divide-by-zero and overflow behaviour, rounding mode, string comparison and date arithmetic differences.
Keep the same output columns and order. Reply with only the corrected Databricks SQL in one ```sql block."""


@dataclass
class RepairResult:
    fixed: bool
    final_sql: str
    rounds: list = field(default_factory=list)


def _fmt_db(db: dict) -> str:
    lines = []
    for t, rows in db.items():
        lines.append(f"{t}: " + ("(empty)" if not rows else "; ".join(str(tuple(map(str, r))) for r in rows)))
    return "\n".join(lines)


def ask_claude(client: anthropic.Anthropic, source_sql: str, translation: str, db: dict,
               src_out: str, tgt_out: str, reason: str) -> str:
    prompt = (f"PostgreSQL (source of truth):\n```sql\n{source_sql}\n```\n\n"
              f"Current Databricks translation:\n```sql\n{translation}\n```\n\n"
              f"Counterexample database (minimal):\n{_fmt_db(db)}\n\n"
              f"PostgreSQL returns: {src_out}\nDatabricks returns: {tgt_out}\nDifference: {reason}")
    resp = client.beta.messages.create(
        model=MODEL,
        max_tokens=16000,
        output_config={"effort": "medium"},
        betas=["server-side-fallback-2026-07-01"],
        fallbacks="default",
        system=SYSTEM,
        messages=[{"role": "user", "content": prompt}],
    )
    if resp.stop_reason == "refusal":
        raise RuntimeError("model declined the request")
    text = "".join(b.text for b in resp.content if b.type == "text")
    m = re.search(r"```(?:sql)?\s*(.*?)```", text, re.S | re.I)
    return (m.group(1) if m else text).strip().rstrip(";")


def repair_loop(checker: Checker, first_db: dict, max_rounds: int = 3, search_budget: int = 40,
                client: anthropic.Anthropic | None = None) -> RepairResult:
    client = client or anthropic.Anthropic()
    suite = [shrink(checker, first_db)]
    current = checker.target_sql
    rounds = []
    for r in range(1, max_rounds + 1):
        db = suite[-1]
        c, rs, rt = checker.run(db, current)
        proposal = ask_claude(client, checker.source_sql, current, db, rs.short(), rt.short(), c.reason)
        # regression suite first, then a fresh search
        failing = None
        for old in suite:
            c2, _, _ = checker.run(old, proposal)
            if not c2.equal:
                failing = old
                break
        if failing is None:
            v = verify(checker, "edge", budget=search_budget, seed=100 + r, target_sql=proposal)
            if v.found:
                failing = shrink(checker, v.db, target_sql=proposal)
        rounds.append(dict(round=r, proposal=proposal, passed=failing is None))
        current = proposal
        if failing is None:
            return RepairResult(True, proposal, rounds)
        suite.append(failing)
    return RepairResult(False, current, rounds)
