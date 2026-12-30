# MigraProof: complete workflow

How the whole system works, end to end: what you click, what happens inside, and what you should see.

---

## 1. The big picture

```
                 ┌────────────────────────────── SOURCE (before) ──────────────────────────────┐
                 │  PostgreSQL 16, schema tpch: TPC-H SF1, 8,661,245 rows, 8 tables, 1.76 GB   │
                 │  + the client's application (Order Insights API, 10 endpoints, PostgreSQL)  │
                 └───────────────┬─────────────────────────────────────────────┬──────────────┘
                                 │ 1. MIGRATE (parallel job graph)             │ 3. RECORD responses
                                 ▼                                             ▼    (golden answers)
                 ┌──────────────────────────── TARGET (after) ────────────────────────────────┐
                 │  Spark 4.3 lakehouse (Parquet files, ANSI SQL), standing in for Databricks  │
                 └───────────────┬─────────────────────────────────────────────┬──────────────┘
                                 │ 2. VERIFY: data checksums + 32 queries      │ 4. REPLAY same requests
                                 ▼                                             ▼    and compare
                 ┌────────────────────────────────────────────────────────────────────────────┐
                 │ DIAGNOSE every difference:                                                  │
                 │   tiny counterexample found → translation bug → verified fix → re-check     │
                 │   no counterexample         → data defect → reconciliation names the rows   │
                 └────────────────────────────────────────────────────────────────────────────┘
```

**In one line:** move an 8.66M-row warehouse from PostgreSQL to a Spark lakehouse in parallel. Then prove the data,
the 32 queries and the client's application all give the same answers, and fix any SQL translation that doesn't.

**Components:**

| Part | File | Role |
|---|---|---|
| Source warehouse builder | `migraproof/warehouse.py` | Generates TPC-H with DuckDB and bulk-loads PostgreSQL. Adds keys, indexes and statistics |
| Engines | `migraproof/engines.py` | Local PostgreSQL 16 (pgserver) and Spark 4.3 (pyspark, ANSI mode, UTC), with crash recovery |
| Job queue | `migraproof/jobs.py` | Durable SQLite queue: DAG dependencies, leases, retries, events |
| Migration | `migraproof/migrate.py` | Copy, register, reconcile, query and counterexample job handlers, plus fault injection |
| Verifier | `verifier.py`, `generators.py`, `compare.py`, `analyze.py`, `inline.py` | Tiny-database counterexample search, shrinking, SQL-aware comparison |
| Auto-fix | `migraproof/autofix.py` | Dialect rewrite rules. A fix is kept only if it passes every counterexample plus 40 fresh tests |
| Application replay | `migraproof/appreplay.py` | The client's app, and record/replay/diagnose for it |
| API and live stream | `server.py` | FastAPI, Server-Sent Events, serves the web app |
| Web app | `web/src/*.tsx` | React and TypeScript: Live migration, Application before / after, Check a query, Evidence |

---

## 2. One-time setup

```powershell
cd migraproof
py -3.11 -m venv .venv; .venv\Scripts\activate
pip install sqlglot pgserver "psycopg[binary]" pyspark jdk4py pandas hypothesis anthropic matplotlib fastapi uvicorn duckdb pyarrow psutil
python setup_spark.py                  # lets Spark run on the bundled Java
python -m migraproof.warehouse --sf 1  # builds the 1.76 GB source warehouse (about 70 s)
cd web; npm install; npm run build; cd ..
```

## 3. Start it (every time)

```powershell
cd migraproof
.venv\Scripts\python server.py
```

Open **http://localhost:8765**. Wait for the green dot **"PostgreSQL 16 · Spark 4.3 ready"** (about 10 s).

---

## 4. Stage 1: Live migration (tab "Live migration")

### What you choose (input)

- **Faults to inject:** tick the ones to simulate. The demo default is all three:
  - **Lost batch:** 3 rows silently dropped from one lineitem partition.
  - **Lossy type mapping:** `l_extendedprice` stored as DECIMAL(15,1), which loses the cents digit.
  - **Worker crash:** the copy of orders partition 3 dies on its first attempt.
- **Workers:** the number of parallel job runners (default 6).
- Click **Start migration**.

### What happens inside

The run is a dependency graph of **about 92–98 jobs** on a durable queue:

```
copy(table, partition) ×42 ──► register(table) ──► reconcile(table)
                                     └──► query(q) ×32  [once every table it reads is registered]
                                                  └──► counterexample(q)  [added at runtime, only if q mismatches]
```

1. **Copy (×42 jobs).**
   - Tables are split into key ranges: lineitem 16, orders 8, part, partsupp and customer 4 each, small tables 1.
   - Each worker streams its range out with `COPY … TO STDOUT`, parses it with Arrow (typed, with no Python loop
     per row), and writes one Parquet file.
   - **Idempotent:** a retry overwrites the same file.
   - **Biggest jobs first,** so no worker sits idle at the end.
2. **Register (×8).** Exposes each table's Parquet files to Spark and counts the rows.
3. **Reconcile (×8).**
   - Each engine hashes every row (md5 of all its columns) and puts it in one of 64 buckets by a hash of the key.
     It returns only (row count, hash sum) per bucket.
   - Buckets that match are green. Buckets that differ are red, and only those are compared row by row.
   - The result names the **missing rows**, **extra rows** and **changed columns**, with before and after values.
4. **Query (×32).**
   - The 22 TPC-H queries and 10 legacy reports are translated by sqlglot (PostgreSQL to Databricks SQL).
   - Each one runs at **full scale on both engines** and the results are compared. The comparison ignores row order
     unless the query has ORDER BY, and tolerates decimal precision.
5. **Counterexample (only for mismatches).**
   - The system searches for tiny databases (1–4 rows) on which the two queries disagree.
   - **Found:** a translation bug. The database is shrunk to the minimum, the root cause explained, and a verified fix found.
   - **Not found:** the translation is sound. The difference comes from the data, in a table reconciliation flagged.
6. **Reliability.**
   - Crashed jobs retry with exponential backoff, up to 3 attempts.
   - A dead worker's lease expires, so its job is picked up again.
   - A job that fails permanently skips everything that depends on it.
   - Everything is in SQLite, so run history survives a restart.

### What you see live

KPIs (status, elapsed time, rows migrated, rows per second, jobs, retries), partition squares turning green, bucket
grids, worker lanes, the event log, and query tiles. Click any query tile for its details.

### Expected result

| | With all 3 faults | Clean (no faults) |
|---|---|---|
| Time (6 workers) | about 125–135 s | about 65–80 s |
| Retries | 1 (the injected crash) | 0 |
| Data | lineitem differs: **6,001,212 vs 6,001,215 rows**, all 64 buckets red, `l_extendedprice 49492.32 → 49492.30` | **All 8 tables identical** |
| Translation | **5 bugs, 5 fixed** | 5 bugs, 5 fixed |
| Workload | **22 / 32 identical**. 5 differ because of the data: q01, q07, q09, q10, supplier_nation_revenue | **27 / 32 identical** (the other 5 are the fixed bugs) |

**The 5 translation bugs sqlglot leaves in place:**

| Query | Bug | Fix |
|---|---|---|
| avg_part_size_by_brand, customers_per_nation_k | Integer division: PostgreSQL `7/2 = 3`, Databricks `3.5` | `DIV` |
| orders_by_weekday | Day of week: PostgreSQL Sunday = 0, Databricks Sunday = 1 | `DAYOFWEEK(x) - 1` |
| transit_days_by_mode | `date - date`: a number in PostgreSQL, an INTERVAL in Databricks | `DATEDIFF(end, start)` |
| part_type_family | `SUBSTRING(s FROM 0 FOR n)`: different length | start 1, length n − 1 |

---

## 5. Stage 2: The application, before and after (tab "Application before / after")

**The question it answers:** does the client's application behave the same after the migration?
The method is golden-master testing, also called record and replay.

**The application:** the "Order Insights API" has **10 endpoints** written for PostgreSQL, called with **22 real requests**.

| Endpoint | Reads |
|---|---|
| `GET /orders/{orderkey}` | lineitem, part |
| `GET /customers/{custkey}` | customer, nation, orders |
| `GET /customers/{custkey}/orders` | orders |
| `GET /revenue/monthly?year=` | orders |
| `GET /orders/by-weekday?year=` | orders |
| `GET /kpis/fulfilment?year=` | orders |
| `GET /shipping/transit?mode=` | lineitem |
| `GET /catalog/brands?mfgr=` | part |
| `GET /parts/{partkey}/stock` | partsupp, supplier |
| `GET /suppliers/top?nation=` | lineitem, supplier, nation |

### Steps

1. **Record on PostgreSQL (before migration).** All 22 requests run on PostgreSQL. Every response is stored as the
   golden answer. This takes about 5 s.
2. **Replay on lakehouse (after migration).**
   - The app's `DATABASE` setting switches from `postgresql` to `lakehouse`. Same code, same requests.
   - The SQL is as sqlglot translated it.
   - Every response is compared with its golden answer.
   - Every endpoint that differs is diagnosed automatically, the same way as in Stage 1: counterexample means code
     bug plus fix, no counterexample means a data defect.
3. **Apply verified fixes and replay.** The proven fixes are patched into the migrated endpoints, and all 22
   requests are replayed again.

Click any request row to see:
- the PostgreSQL code next to the lakehouse code (with the fix diff),
- the golden response next to the new response, with differing rows marked,
- the diagnosis.

### Expected result

| Lakehouse | Replay as translated | Replay with fixes |
|---|---|---|
| After the faulted migration | **12 / 22 identical** (4 code bugs, 1 data defect) | **19 / 22**. Only `/orders/{id}` is left, reading the damaged lineitem |
| After a clean migration | | **22 / 22: "The application behaves the same on the lakehouse."** |

**The 4 code bugs in the app:**
- `/orders/by-weekday`: day-of-week numbering.
- `/kpis/fulfilment`: integer division.
- `/shipping/transit`: date subtraction.
- `/catalog/brands`: integer division.

`GET /orders/1876004` returns 3 line items against 5 golden ones. Those are exactly the rows the injected fault dropped.

---

## 6. The full demo sequence (about 6 minutes)

| # | Where | Click | Show |
|---|---|---|---|
| 1 | Live migration | **Start migration** (3 faults ticked, 6 workers) | Live copy and the crash retry, then reconciliation catching −3 rows and lost cents, 5 bugs fixed |
| 2 | Live migration | Query tile `orders_by_weekday` | Full-scale diff, 1-row counterexample, cause, fix diff |
| 3 | Live migration | Query tile `q01` | "Data defect, not a translation bug" |
| 4 | Application before / after | **Record on PostgreSQL** | 22 golden responses |
| 5 | Application before / after | **Replay on lakehouse** | 12 / 22, with diagnoses |
| 6 | Application before / after | **Apply 4 fixes and replay** | 19 / 22, with only the data defect left |
| 7 | Live migration | Untick all faults, **Run migration again** | All tables identical |
| 8 | Application before / after | **Apply 4 fixes and replay** | **22 / 22 identical** |

---

## 7. Production version (what you would build at a client)

- **Source and target:** the client's warehouse (Oracle, Teradata, SQL Server) instead of local PostgreSQL;
  Databricks SQL warehouse and Delta tables instead of local Spark.
- **Queue:** the same job design on Postgres (`FOR UPDATE SKIP LOCKED`) or a message broker. Workers become
  Databricks jobs or pods.
- **Live systems (CDC):**
  1. Take a consistent snapshot and note its log position (LSN).
  2. Stream changes from the source's log into Delta with idempotent `MERGE`.
  3. Reconcile both sides **at the same LSN**.
  4. Run in parallel with shadow traffic.
  5. Cut over with a short write freeze, a final reconciliation and a rollback path.
- **Application replay:** requests come from the real app's query log or API traffic, not a fixed list.
  Counterexamples are stored as regression tests and run on every change.

---

## 8. Troubleshooting

| Symptom | Fix |
|---|---|
| "API not running" in the header | Start `server.py`. |
| Dot stays yellow, "Starting engines…" | Wait 10–20 s. Spark takes a moment to start. |
| "The source warehouse is not loaded" | Run `python -m migraproof.warehouse --sf 1` once. |
| Port 8765 already in use | An old server is still running. Close it, or set another port: `$env:PORT=8766`. |
| PostgreSQL won't start after a crash | The server recovers it automatically on start. If it still fails, restart the laptop. |
| Application tab has no recording after a restart | Recordings are in memory. Click **Record on PostgreSQL** again. |
| "the lakehouse has no data" | Run a migration first. |
