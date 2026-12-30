"""Semantics probe: does a sqlglot-translated query behave the same on Postgres and Spark?

Each probe is a tiny self-contained Postgres query (no tables). We translate it
with sqlglot (postgres -> databricks), run both, and report whether the results
match. This checks the dialect "traps" the benchmark relies on before trusting them.

Run:  python -m migraproof.probe
"""
from __future__ import annotations

import json
import sys

import sqlglot

from .compare import compare
from .engines import Postgres, Spark

PROBES: list[tuple[str, str]] = [
    ("null_order_asc", "SELECT x FROM (VALUES (1), (NULL), (2)) AS t(x) ORDER BY x"),
    ("null_order_desc", "SELECT x FROM (VALUES (1), (NULL), (2)) AS t(x) ORDER BY x DESC"),
    ("int_division", "SELECT 7 / 2 AS q"),
    ("int_division_cols", "SELECT a / b AS q FROM (VALUES (7, 2), (-7, 2)) AS t(a, b)"),
    ("round_half_numeric", "SELECT ROUND(2.5) AS r1, ROUND(-2.5) AS r2"),
    ("round_half_float", "SELECT ROUND(CAST(2.5 AS DOUBLE PRECISION)) AS r"),
    ("div_by_zero", "SELECT 1 / 0 AS d"),
    ("int_overflow", "SELECT CAST(2147483647 AS INTEGER) + 1 AS o"),
    ("not_in_with_null", "SELECT 1 AS hit WHERE 1 NOT IN (SELECT y FROM (VALUES (2), (NULL)) AS s(y))"),
    ("concat_null", "SELECT 'a' || NULL AS c"),
    ("string_order_case", "SELECT s FROM (VALUES ('a'), ('B'), ('b'), ('A')) AS t(s) ORDER BY s"),
    ("trailing_space_eq", "SELECT CASE WHEN 'a ' = 'a' THEN 1 ELSE 0 END AS eq"),
    ("substring_zero", "SELECT SUBSTRING('abcdef' FROM 0 FOR 3) AS s"),
    ("extract_dow", "SELECT EXTRACT(DOW FROM DATE '2026-12-13') AS dow"),
    ("date_minus_date", "SELECT DATE '2026-12-31' - DATE '2026-12-01' AS days"),
    ("avg_int", "SELECT AVG(x) AS a FROM (VALUES (1), (2)) AS t(x)"),
    ("count_distinct_null", "SELECT COUNT(DISTINCT x) AS c FROM (VALUES (1), (NULL), (1)) AS t(x)"),
    ("cast_bad_int", "SELECT CAST('12abc' AS INTEGER) AS i"),
    ("mod_negative", "SELECT -7 % 3 AS m"),
    ("greatest_null", "SELECT GREATEST(1, NULL, 3) AS g"),
    ("like_case", "SELECT CASE WHEN 'ABC' LIKE 'a%' THEN 1 ELSE 0 END AS l"),
    ("bool_and_null", "SELECT (NULL AND FALSE) AS b1, (NULL OR TRUE) AS b2"),
]


def main() -> int:
    pg, sp = Postgres(), Spark()
    out = []
    try:
        for name, pg_sql in PROBES:
            try:
                db_sql = sqlglot.transpile(pg_sql, read="postgres", write="databricks")[0]
            except Exception as e:  # noqa: BLE001
                db_sql, tr_err = None, str(e)
            else:
                tr_err = None
            r_pg = pg.run(pg_sql)
            r_sp = sp.run(db_sql) if db_sql else None
            if r_sp is None:
                verdict, why = "TRANSLATE_FAIL", tr_err
            else:
                c = compare(r_pg, r_sp, ordered="ORDER BY" in pg_sql.upper())
                verdict, why = ("SAME" if c.equal else "DIFF"), c.reason
            out.append(
                dict(probe=name, verdict=verdict, why=why, postgres_sql=pg_sql, databricks_sql=db_sql,
                     postgres=r_pg.short(), spark=r_sp.short() if r_sp else None)
            )
            print(f"{verdict:14s} {name:22s} pg={r_pg.short(4):40s} spark={(r_sp.short(4) if r_sp else '-')}")
            if verdict != "SAME":
                print(f"{'':14s} {'':22s} translated: {db_sql}")
    finally:
        sp.close()
        pg.close()
    with open("results/probe.json", "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2, default=str)
    diffs = sum(o["verdict"] != "SAME" for o in out)
    print(f"\n{diffs}/{len(out)} probes behave differently after sqlglot translation")
    return 0


if __name__ == "__main__":
    sys.exit(main())
