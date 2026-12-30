"""Experiments.

Phase A  real bugs:   verify sqlglot's own postgres->databricks translations.
Phase B  gold:        hand-fixed translations for the queries where Phase A found
                      a bug; re-verified with a large budget.
Phase C  kill rate:   plant one known bug per mutant into the gold translations,
                      then measure which search strategy exposes each bug.

Run:  python -m migraproof.experiments [A|C|all] [--budget 30] [--seeds 3]
"""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import sqlglot

from .bench import QUERIES
from .engines import Postgres, Spark
from .generators import Bandit
from .gold import GOLD
from .mutants import mutate
from .schema import RETAIL
from .verifier import Checker, db_rows, shrink, verify

OUT = Path("results")
OUT.mkdir(exist_ok=True)


def translations() -> dict[str, str]:
    return {q: sqlglot.transpile(s, read="postgres", write="databricks")[0] for q, s in QUERIES.items()}


def phase_a(pg, sp, budget: int = 60):
    rows = []
    for qid, src in QUERIES.items():
        tgt = translations()[qid]
        ck = Checker(RETAIL, pg, sp, src, tgt)
        hits = {}
        for strat in ("sample", "edge", "random"):
            v = verify(ck, strat, budget=budget, seed=11)
            if v.found:
                hits[strat] = v
        found = min(hits.values(), key=lambda v: db_rows(v.db)) if hits else None
        rec = dict(query=qid, translation=tgt, bug=bool(found), precision_warning=ck.precision_example,
                   caught_by={s: v.tests for s, v in hits.items()})
        if found:
            small = shrink(ck, found.db, max_tries=150)
            c, rs, rt = ck.run(small)
            rec.update(strategy=found.strategy, tests=found.tests, reason=c.reason, kind=c.kind,
                       counterexample={k: [list(map(str, r)) for r in v] for k, v in small.items()},
                       rows=db_rows(small), source_out=rs.short(), target_out=rt.short())
        print(f"[A] {qid:26s} {'BUG' if found else 'ok '}  {rec.get('reason', '')[:110]}")
        rows.append(rec)
    (OUT / "phase_a_real_bugs.json").write_text(json.dumps(rows, indent=2, default=str))
    return rows


def phase_b(pg, sp, budget: int = 150):
    rows = []
    for qid, gold in GOLD.items():
        ck = Checker(RETAIL, pg, sp, QUERIES[qid], gold)
        bad = None
        for strat in ("sample", "edge", "random"):
            v = verify(ck, strat, budget=budget, seed=5)
            if v.found:
                bad = v
                break
        print(f"[B] {qid:26s} gold {'STILL WRONG: ' + bad.comparison.reason[:90] if bad else 'verified'}")
        rows.append(dict(query=qid, gold=gold, verified=not bad))
    (OUT / "phase_b_gold.json").write_text(json.dumps(rows, indent=2))
    return rows


def phase_c(pg, sp, budget: int = 30, seeds: int = 3):
    base = translations()
    base.update(GOLD)
    mutants = [m for q, s in base.items() for m in mutate(q, s)]
    print(f"[C] {len(mutants)} mutants x strategies (budget {budget}, seeds {seeds})")
    rows = []
    bandits = {s: Bandit(seed=s) for s in range(seeds)}  # bandit learns across mutants, per seed
    t0 = time.time()
    for i, m in enumerate(mutants):
        ck = Checker(RETAIL, pg, sp, QUERIES[m.query_id], m.sql)
        rec = dict(query=m.query_id, op=m.op, site=m.site, sql=m.sql)
        v = verify(ck, "sample")
        rec["sample"] = dict(found=v.found, tests=1)
        for strat in ("random", "edge", "bandit"):
            res = []
            for s in range(seeds):
                v = verify(ck, strat, budget=budget, seed=1000 + s, bandit=bandits[s] if strat == "bandit" else None)
                res.append(dict(found=v.found, tests=v.tests, arm=v.arm))
            rec[strat] = res
        rows.append(rec)
        flags = " ".join(f"{k}={'Y' if (rec[k]['found'] if k == 'sample' else any(r['found'] for r in rec[k])) else '.'}"
                         for k in ("sample", "random", "edge", "bandit"))
        print(f"[C] {i + 1:3d}/{len(mutants)} {m.query_id:24s} {m.op:24s} {flags}  ({time.time() - t0:.0f}s)")
        (OUT / "phase_c_mutants.json").write_text(json.dumps(rows, indent=2))
    (OUT / "bandit_arms.json").write_text(json.dumps({s: b.stats() for s, b in bandits.items()}, indent=2))
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("phase", nargs="?", default="all")
    ap.add_argument("--budget", type=int, default=30)
    ap.add_argument("--seeds", type=int, default=3)
    a = ap.parse_args()
    pg, sp = Postgres(), Spark()
    try:
        if a.phase in ("A", "all"):
            phase_a(pg, sp)
        if a.phase in ("B", "all"):
            phase_b(pg, sp)
        if a.phase in ("C", "all"):
            phase_c(pg, sp, a.budget, a.seeds)
    finally:
        sp.close()
        pg.close()


if __name__ == "__main__":
    main()
