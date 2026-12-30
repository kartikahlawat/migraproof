# MigraProof: migrate a warehouse to the lakehouse, and prove nothing changed

Moving data and translating SQL from a warehouse to a lakehouse is largely tooled. Showing that the answers are still
the same is the harder part. MigraProof migrates a TPC-H warehouse from PostgreSQL to a Spark lakehouse, then checks
the data, the queries and an application's API responses, and explains every difference as either a translation bug
or a data defect.

**Stack:** Python, PostgreSQL 16, PySpark 4.3, sqlglot, FastAPI, SQLite, React + TypeScript (Vite)

## Highlights

- 8.66M rows copied by a parallel job graph with retries and leases, then reconciled by bucketed row checksums.
- Finds a 1-2 row database that shows a SQL translation is wrong, and searches for a verified fix.
- Found 4 real bugs in sqlglot 30.40's PostgreSQL to Databricks translations on a 26-query benchmark.
- On planted bugs, edge-seeded search caught 90% of the non-equivalent ones, against 44% for a sample-data comparison.

**Contents:** [Live migration](#live-migration-the-main-demo) · [Verification core](#the-verification-core-prove-a-query-translation-or-show-the-2-row-database-that-breaks-it) · [Results](#results-measured-on-this-benchmark-december-2026) · [How it works](#how-it-works) · [Run it](#run-it) · [Limits](#honest-limits) · [Full walkthrough](WORKFLOW.md)

## Live migration (the main demo)

Source: TPC-H scale factor 1 in PostgreSQL 16 (8,661,245 rows, 8 tables, 1.76 GB, with keys and indexes).
Target: a Spark 4.3 lakehouse of Parquet files in ANSI SQL mode, standing in for Databricks. Workload: the 22 TPC-H
queries plus 10 legacy analyst reports.

```
copy(table, key-range partition) ×42 ─► register(table) ─► reconcile(table)
                                              └─► query(q) [after every table q reads] ─► counterexample(q) [only on mismatch]
```

| Concern | How it's built |
|---|---|
| Scheduling | DAG of jobs on a durable SQLite queue (`migraproof/jobs.py`). Atomic claim (`BEGIN IMMEDIATE`), dependency gating, worker leases (a dead worker's job is re-claimed), retries with exponential backoff, skip-downstream on permanent failure, longest-job-first priority. At-least-once delivery, so every handler is idempotent (a retry overwrites its own Parquet file). The design maps onto Postgres `SKIP LOCKED` or a broker in production |
| Data movement | Each worker streams its key range out with `COPY ... TO STDOUT`, parses it with Arrow's typed CSV reader (no per-row Python), and writes Parquet. 8.66M rows copied in about 15 s, with a peak of 2.4M rows/s on 6 workers |
| Reconciliation | No data is shipped between engines. Each engine hashes every row (md5 of its canonical text form), assigns rows to 64 buckets by a hash of the key, and returns (count, hash sum) per bucket. Only buckets that differ are drilled into, row by row, to name the missing, extra and changed rows and the changed columns |
| Workload check | Every query is translated by sqlglot and run at full scale on both engines. Comparison is multiset-based and respects ORDER BY |
| Diagnosis | A query that disagrees at scale is escalated (the DAG grows at runtime) to a tiny-database counterexample search. **Counterexample found**: a translation bug, so it's shrunk to 1–2 rows and gets a verified rewrite. **None found**: the translation is sound, and the difference is a data defect in a table that reconciliation flagged |
| Live UI | Server-Sent Events push the run state and job log twice a second. Run history persists in the store and survives a server restart |
| Fault injection | A lost batch (3 rows dropped), a lossy type mapping (DECIMAL(15,2) to (15,1)), and a worker crash mid-copy |

**Measured run with all three faults on (6 workers): 132 s end to end, 98 jobs.**
- The crash was retried.
- The lost batch was caught exactly: lineitem has 6,001,212 rows against 6,001,215 in the source.
- The type-mapping bug was caught in all 64 lineitem buckets, with `l_extendedprice 49492.32 → 49492.30` named.
- 5 translation bugs were found and all 5 fixed and re-verified: integer division twice, day-of-week numbering, date subtraction, and SUBSTRING from 0.
- 5 query mismatches were correctly attributed to the data, not the translation.
- 22 of 32 queries matched at full scale (decimal differences within Spark's precision are tolerated).
- On a clean run (no faults), all 8 tables are identical and 27 of 32 queries are identical; the other 5 are the 5 translation bugs, all fixed.

### The application, before and after (tab "Application before / after")

The client's application ("Order Insights API", `migraproof/appreplay.py`) has 10 endpoints written for PostgreSQL,
over the same TPC-H warehouse. Golden-master testing:

1. **Record** 22 real requests on PostgreSQL. The responses are the golden answers.
2. **Replay** them on the lakehouse. Only the database connection changes, and the code is as sqlglot translated it.
   Every response is compared with its golden answer.
3. Each endpoint that differs is **diagnosed**: a tiny counterexample means the code is wrong, and a verified fix is
   searched for. No counterexample means the data is wrong.
4. **Apply the fixes and replay.**

Measured:

| Lakehouse | As translated | With verified fixes |
|---|---|---|
| From the faulted migration | 12 / 22 identical | 19 / 22 (the 3 left are `/orders/{id}` reading the damaged lineitem) |
| From a clean migration | | **22 / 22 identical** |

The 4 code bugs: day-of-week numbering, integer division (twice), and date subtraction.

```powershell
python -m migraproof.warehouse --sf 1     # build the source warehouse (about 70 s)
python server.py                           # http://localhost:8765, Live migration tab
```

---

## The verification core: prove a query translation, or show the 2-row database that breaks it

Translating legacy SQL to Databricks is close to solved: sqlglot, LLMs and Databricks' free Lakebridge all do it.
**Proving the translation returns the same answer on every possible input is not solved.** Reconciliation compares
the tables you already have, but many translation bugs only appear on inputs your current data happens not to contain:
NULLs, zeros, ties, a Sunday, an odd quantity.

MigraProof searches for a **counterexample database**: a tiny set of rows on which the source query (PostgreSQL)
and the translated query (Databricks SQL / Spark, ANSI mode) disagree. It then shrinks that database to the
minimum. Rule-based fixes are then tried, and one is kept only if it passes every past counterexample plus a fresh
search. A separate module, `migraproof/repair.py`, can ask Claude for a repair under the same checks; the web app
does not use it.

## Results (measured on this benchmark, December 2026)

**1. Real bugs in an open-source translator.** sqlglot 30.40 translated 26 PostgreSQL analytics queries to
Databricks SQL. MigraProof refuted **4 of them**, each with a **1-2 row** counterexample:

| Query | Bug | PostgreSQL | Databricks (sqlglot) |
|---|---|---|---|
| `avg_units_per_status` | `SUM(qty) / COUNT(*)`: integer division becomes fractional | `0` | `0.5` |
| `half_qty` | `qty / 2`: same | `3` | `3.5` |
| `orders_by_weekday` | `EXTRACT(DOW ...)`: Sunday = 0 in Postgres, 1 in Spark | `5` | `6` |
| `days_to_pay` | `date - date`: integer days becomes an INTERVAL | `767` | `767 days` (interval) |

Two more (`payment_ratio`, `avg_discount`) differ only past 6 significant digits, because Spark caps decimal
division/AVG scale. These are reported as *precision* warnings, not bugs. Corrected translations (`DIV`,
`DAYOFWEEK(d) - 1`, `DATEDIFF`) were verified with 150-test searches.

**2. Planted-bug experiment.** 48 mutants (one known bug each, 21 bug types) of the verified translations:

![detection rate](results/kill_rate.png)

| Strategy | Detection (all 48) | Detection (32 non-equivalent) |
|---|---|---|
| Client sample data: one comparison on a 300-order snapshot (what reconciliation does) | 29% | 44% |
| Random small tables (30 tests) | 40% | 59% |
| **Edge-seeded small tables (30 tests)** | **60%** | **90%** |
| Edge + Thompson-sampling bandit (30 tests) | 60% | 91% |

Every one of the 32 non-equivalent mutants is caught by at least one strategy. The 16 never caught were each
reviewed and are equivalent (for example a NULL-safe join on a never-NULL primary key). Median tests to detect: 2.

![detection vs budget](results/detection_vs_budget.png)

**What didn't work as hoped:** the bandit only ties plain edge-seeding here. The mixed edge generator already
combines every trick, and most bugs fall within 2 tests, so there is little left to learn. The bandit should matter
when each test is expensive (about 1 s per query on a remote warehouse vs about 70 ms on local Spark) or across
many query families. Two blind spots surfaced in the first run (a dropped ORDER BY tie-breaker under `LIMIT 5`, and
ROUND vs BROUND). Both were fixed with general changes: size tables past any LIMIT, and add round-number values.

![by bug type](results/kill_by_bug_type.png)

## How it works

```
source SQL ──► sqlglot transpile ──► target SQL
     │                                   │
     └──► analyze AST: literals, denominators, join keys, ORDER BY keys
                    │
      search loop:  generator (sample | random | edge-seeded | bandit-chosen arm)
                    → tiny DB (1-4 rows/table, respects NOT NULL + PKs)
                    → inline as typed VALUES CTEs in BOTH dialects
                    → run on PostgreSQL 16 and Spark 4.3 → compare
                    → mismatch? → ddmin shrink → minimal counterexample
                    → rewrite-rule fix → regression suite + fresh search
```

| Piece | File | Notes |
|---|---|---|
| Engines | `migraproof/engines.py` | Real PostgreSQL 16 via `pgserver`, Spark 4.3 via `pyspark`, both local, no Docker |
| Inlining | `migraproof/inline.py` | Every table read becomes a typed `VALUES` CTE, so there's no DDL and one engine call per test |
| Comparison | `migraproof/compare.py` | Bag semantics; tie-aware ordering (ties may shuffle, NULL placement may not); numeric tolerance; errors are results; differences only past 6 significant digits or 6 decimal places (Spark's decimal scale) are reported as *precision*, not bugs |
| Analysis | `migraproof/analyze.py` | Collects constants, denominators, join pairs and ORDER BY output positions from the AST |
| Generators | `migraproof/generators.py` | `sample` (status quo: one realistic snapshot), `random`, `edge` (constants ±1, NULLs, zeros, ties, case/space variants, FK-consistent keys), `bandit` (Thompson sampling over 7 trick families) |
| Shrinking | `migraproof/verifier.py` | ddmin-style row removal, then value simplification, never violating constraints |
| Planted bugs | `migraproof/mutants.py` | 21 operators modelling real translator mistakes (integer division, NULL-safe joins, NOT IN rewrites, CONCAT_WS, BETWEEN end, rank vs row_number, …) |
| LLM repair (optional, not wired into the app) | `migraproof/repair.py` | Claude (`claude-opus-5-5`) gets the source, translation, minimal DB and both outputs, and returns fixed SQL, which must pass the regression suite plus a fresh search |
| Auto-fix | `migraproof/autofix.py` | Tries dialect rewrite rules (from the probe) on the translation, and keeps one only if it passes every counterexample plus 40 fresh tests. No LLM needed |
| API | `server.py` | FastAPI: `/api/translate`, `/api/verify`, `/api/benchmark`. Also serves the web app |
| Web app | `web/` | TypeScript + React (Vite). Input: source SQL, translated SQL, schema, search budget. Output: verdict, minimal counterexample, both results with the differences marked, root cause, verified fix |

## Run it

Needs Python 3.11, Node.js and a few GB of free disk and RAM. PostgreSQL and Java come from pip packages, so no Docker
or separate installs. Commands are for Windows PowerShell.

```powershell
py -3.11 -m venv .venv; .venv\Scripts\activate
pip install -r requirements.txt
python setup_spark.py          # lets Spark 4.3 run on jdk4py's slim Java (patches one launcher flag)
python -m migraproof.warehouse --sf 1   # source warehouse: TPC-H SF1, 8.66M rows into PostgreSQL (about 70 s, once)
cd web; npm install; npm run build; cd ..
python server.py               # open http://localhost:8765
```

To reproduce the benchmark results and charts:

```powershell
python -m migraproof.probe     # 22 micro-queries: which semantics differ after translation
python -m migraproof.experiments all --budget 30 --seeds 3
python -m migraproof.report    # summary.md + charts in results/
```

No API key is needed. The optional LLM repair module uses Claude: run `ant auth login` or set `ANTHROPIC_API_KEY`.

## Honest limits

- **Bounded search, not proof.** "No counterexample in N tests" is evidence. SMT-based bounded verification
  (VeriEQL, OOPSLA 2024) can add proofs for the dialects it supports; VeriEQL found 96% of non-equivalent pairs
  have counterexamples under 3 rows, which is why small-table search works.
- The source engine is PostgreSQL standing in for a legacy warehouse. The same harness takes any engine with a Python driver.
  Local Spark approximates Databricks SQL (ANSI on). Confirm final counterexamples on a Databricks SQL warehouse.
- String collation: the TPC-H source uses byte-order collation (`COLLATE "C"`), as Spark does. A source with a linguistic collation would show ORDER BY differences, which the probe reports.
- Snapshot migration only: incremental (CDC) replication while both systems are live is not built. The design for it is in WORKFLOW.md.
- The application's recorded responses are kept in memory, so record again after restarting the server.
- Benchmark: 26 analytics queries over a 3-table retail schema. Results are measured on this benchmark, not general claims.
