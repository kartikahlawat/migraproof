"""Build the SOURCE warehouse: TPC-H data in PostgreSQL, the system being migrated away from.

    python -m migraproof.warehouse --sf 1      # ~8.7M rows, lineitem = 6.0M

DuckDB's dbgen generates the standard TPC-H tables; they are bulk-loaded into PostgreSQL schema `tpch`
with server-side COPY, then primary keys, foreign-key indexes and statistics are added, as a real
source warehouse would have.
"""
from __future__ import annotations

import argparse
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TABLES = ["region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"]
KEYS = {
    "region": ["r_regionkey"], "nation": ["n_nationkey"], "supplier": ["s_suppkey"], "customer": ["c_custkey"],
    "part": ["p_partkey"], "partsupp": ["ps_partkey", "ps_suppkey"], "orders": ["o_orderkey"],
    "lineitem": ["l_orderkey", "l_linenumber"],
}
INDEXES = ["orders(o_custkey)", "lineitem(l_partkey)", "lineitem(l_suppkey)", "customer(c_nationkey)",
           "supplier(s_nationkey)", "partsupp(ps_suppkey)", "lineitem(l_shipdate)", "orders(o_orderdate)"]


def data_dir(sf: float) -> Path:
    return ROOT / "data" / f"tpch_sf{sf:g}"


def generate(sf: float) -> dict:
    import duckdb

    d = data_dir(sf)
    d.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("INSTALL tpch; LOAD tpch")
    con.execute(f"CALL dbgen(sf={sf})")
    schema = {}
    for t in TABLES:
        con.execute(f"COPY {t} TO '{(d / f'{t}.csv').as_posix()}' (HEADER false, DELIMITER '|')")
        schema[t] = [(r[0], r[1]) for r in con.execute(f"DESCRIBE {t}").fetchall()]
    con.close()
    return schema


def load_postgres(pg, sf: float, schema: dict, log=print) -> dict:
    d = data_dir(sf)
    counts = {}
    pg.execute_script("DROP SCHEMA IF EXISTS tpch CASCADE; CREATE SCHEMA tpch;")
    for t in TABLES:
        collate = ' COLLATE "C"'  # byte-order collation, like most legacy warehouses (and Spark)
        cols = ", ".join(f"{c} {ty}{collate if ty.upper().startswith('VARCHAR') else ''} NOT NULL"
                         for c, ty in schema[t])
        t0 = time.time()
        pg.execute_script(f"CREATE TABLE tpch.{t} ({cols});"
                          f"COPY tpch.{t} FROM '{(d / f'{t}.csv').as_posix()}' WITH (FORMAT csv, DELIMITER '|');"
                          f"ALTER TABLE tpch.{t} ADD PRIMARY KEY ({', '.join(KEYS[t])});")
        counts[t] = pg.run(f"SELECT COUNT(*) FROM tpch.{t}").rows[0][0]
        log(f"  loaded tpch.{t:<9} {counts[t]:>10,} rows  {time.time() - t0:6.1f}s")
    for i, ix in enumerate(INDEXES):
        pg.execute_script(f"CREATE INDEX ix_{i} ON tpch.{ix};")
    pg.execute_script("ANALYZE;")
    return counts


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--sf", type=float, default=1.0)
    a = ap.parse_args()
    from .engines import Postgres

    t0 = time.time()
    sch = generate(a.sf)
    print(f"generated TPC-H sf={a.sf:g} in {time.time() - t0:.1f}s")
    pg = Postgres()
    t1 = time.time()
    c = load_postgres(pg, a.sf, sch)
    print(f"loaded {sum(c.values()):,} rows into PostgreSQL in {time.time() - t1:.1f}s")
    for f in data_dir(a.sf).glob("*.csv"):
        f.unlink()
