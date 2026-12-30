import { useEffect, useMemo, useRef, useState } from "react";
import type { Output, Table } from "./api";
import { DbTable, ResultTable } from "./Check";
import { Code, SqlDiff } from "./sql";

type Part = { status: string; attempts: number; worker: string | null; injected: string | null };
type Findings = {
  missing: number; extra: number; changed: number; columns: Record<string, number>; buckets_checked: number;
  samples: { kind: string; key: Record<string, number>; diffs?: Record<string, [string, string]> }[];
};
type TableState = {
  name: string; rows: number; bytes: number; copied: number; parts: Part[]; register: string | null;
  target_rows: number | null; reconcile: string | null; buckets: string[] | null; findings: Findings | null;
  reconcile_seconds: [number, number] | null;
};
type QueryResult = {
  status: string; kind: string; reason: string; target: string; pg_ms: number; spark_ms: number; rows: number | null;
  source: Output & { total_rows: number }; target_out: Output & { total_rows: number };
};
type CE = {
  found: boolean; tests: number; rows: number; rows_before: number; tables: Table[]; source: Output; target_out: Output;
  reason: string; fix: { found: boolean; sql: string | null; fresh_tests: number; candidates: number; causes: { title: string; why: string }[] };
};
type QueryState = {
  name: string; group: string; tables: string[]; sql: string; status: string | null; result: QueryResult | null;
  diagnosis: string | null; data_tables: string[]; counterexample: { status: string; result: CE | null } | null;
};
type State = {
  run: number; status: string; elapsed: number; faults: string[]; workers: number; total_rows: number; copied_rows: number;
  copied_bytes: number; jobs: Record<string, number>; retries: number;
  active: { worker: string; key: string; kind: string; since: number }[]; tables: TableState[]; queries: QueryState[];
};
type Ev = { id: number; ts: number; type: string; data: Record<string, unknown> };
type Info = {
  source: Record<string, { rows: number; bytes: number; columns: number }>; faults: Record<string, string>;
  workload: { name: string; group: string; sql: string; tables: string[] }[]; running: boolean; latest: number | null;
};

const fmt = (n: number) => n.toLocaleString("en-US");
const gb = (b: number) => (b >= 1e9 ? `${(b / 1e9).toFixed(2)} GB` : `${(b / 1e6).toFixed(0)} MB`);

function Kpi({ label, value, sub }: { label: string; value: string; sub?: string }) {
  return <div className="kpi"><span>{label}</span><b>{value}</b>{sub && <small>{sub}</small>}</div>;
}

function Buckets({ b }: { b: string[] | null }) {
  if (!b) return <div className="bk bk-empty" title="not reconciled yet" />;
  return (
    <div className="bk" title={`${b.filter((x) => x === "bad").length} of ${b.length} buckets differ`}>
      {b.map((s, i) => <i key={i} className={`bk-${s}`} />)}
    </div>
  );
}

function TableRow({ t }: { t: TableState }) {
  const pct = t.rows ? (100 * t.copied) / t.rows : 0;
  const bad = t.buckets?.filter((x) => x === "bad").length ?? 0;
  const f = t.findings;
  const rowDiff = t.target_rows !== null ? t.target_rows - t.rows : null;
  return (
    <>
      <tr>
        <td className="mono tname">{t.name}</td>
        <td className="mono r">{fmt(t.rows)}</td>
        <td>
          <div className="prog"><span style={{ width: `${pct}%` }} className={pct >= 100 ? "full" : ""} /></div>
          <div className="parts">{t.parts.map((p, i) => (
            <i key={i} className={`pt pt-${p.status}${p.attempts > 1 ? " retried" : ""}${p.injected ? " inj" : ""}`}
              title={`partition ${i}: ${p.status}${p.worker ? ` on ${p.worker}` : ""}${p.attempts > 1 ? `, attempt ${p.attempts}` : ""}${p.injected ? ` · fault: ${p.injected}` : ""}`} />
          ))}</div>
        </td>
        <td className="mono r">{t.target_rows === null ? <span className="muted">–</span>
          : rowDiff === 0 ? <span className="okc">{fmt(t.target_rows)}</span>
            : <span className="badc" title={`${rowDiff} rows vs source`}>{fmt(t.target_rows)} ({rowDiff! > 0 ? "+" : ""}{rowDiff})</span>}</td>
        <td><Buckets b={t.buckets} /></td>
        <td className="small">
          {t.reconcile === "running" && <span className="muted">hashing on both engines…</span>}
          {t.reconcile === "done" && (bad === 0
            ? <span className="okc">✓ all {t.buckets!.length} buckets match</span>
            : <span className="badc">{bad} buckets differ{f && (f.missing || f.changed || f.extra) ? ": " : ""}
              {f?.missing ? `${f.missing}${f.buckets_checked < bad ? "+" : ""} missing` : ""}{f?.missing && f?.changed ? ", " : ""}
              {f?.changed ? `${f.changed}${f.buckets_checked < bad ? "+" : ""} changed (${Object.keys(f.columns).join(", ")})` : ""}
              {f?.extra ? `, ${f.extra} extra` : ""}</span>)}
          {t.reconcile === "failed" && <span className="badc">reconcile failed</span>}
          {t.reconcile_seconds && <span className="muted"> · PG {t.reconcile_seconds[0]}s / Spark {t.reconcile_seconds[1]}s</span>}
        </td>
      </tr>
      {f && f.samples.length > 0 && (
        <tr className="samples"><td /><td colSpan={5}>
          {f.samples.slice(0, 4).map((s, i) => (
            <div key={i} className="mono small">
              <span className={s.kind === "missing" ? "badc" : "warnc"}>{s.kind}</span>{" "}
              {Object.entries(s.key).map(([k, v]) => `${k}=${v}`).join(", ")}
              {s.diffs && Object.entries(s.diffs).map(([c, [a, b]]) => <span key={c}> · {c}: <b>{a}</b> → <b className="badc">{b}</b></span>)}
            </div>
          ))}
        </td></tr>
      )}
    </>
  );
}

const QSTATUS: Record<string, string> = {
  pass: "pass", precision: "pass*", mismatch: "differs", timeout: "timeout", untranslatable: "can't translate",
};

function QueryTile({ q, on, onClick }: { q: QueryState; on: boolean; onClick: () => void }) {
  const r = q.result;
  const st = q.status === "done" ? r?.status ?? "?" : q.status ?? "queued";
  const cls = st === "pass" || st === "precision" ? "q-pass" : st === "mismatch" ? (q.diagnosis === "data" ? "q-data" : "q-bad")
    : st === "running" ? "q-run" : st === "queued" ? "q-wait" : "q-bad";
  return (
    <button className={`qt ${cls}${on ? " on" : ""}`} onClick={onClick}>
      <span className="qn mono">{q.name}</span>
      <span className="qs">{q.status === "done" ? QSTATUS[st] ?? st : st}
        {st === "mismatch" && q.diagnosis && <em>{q.diagnosis === "translation" ? "translation bug" : q.diagnosis === "data" ? "data defect" : q.diagnosis}</em>}
      </span>
      {r && <span className="qm mono">{(r.pg_ms / 1000).toFixed(1)}s / {(r.spark_ms / 1000).toFixed(1)}s</span>}
    </button>
  );
}

function QueryDetail({ q }: { q: QueryState }) {
  const r = q.result, ce = q.counterexample?.result;
  return (
    <div className="qdetail">
      <div className="qd-h">
        <h3 className="mono">{q.name}</h3>
        <span className="muted small">{q.group === "tpch" ? "TPC-H benchmark query" : "legacy analyst query"} · reads {q.tables.join(", ")}</span>
      </div>
      <div className="pair">
        <div><p className="muted small">PostgreSQL (source)</p><Code sql={q.sql} /></div>
        <div><p className="muted small">Databricks SQL (sqlglot translation)</p>{r ? <Code sql={r.target} /> : <p className="muted">pending</p>}</div>
      </div>
      {r && (
        <>
          <p className="small"><b>Full-scale run:</b> PostgreSQL {(r.pg_ms / 1000).toFixed(2)} s, Spark {(r.spark_ms / 1000).toFixed(2)} s,
            {" "}{r.rows ?? 0} result rows. {r.status === "pass" ? "Results identical." : r.status === "precision" ? "Identical except beyond 6 significant digits (decimal scale)." : r.reason}</p>
          {r.status === "mismatch" && (
            <div className="pair">
              <ResultTable o={r.source} other={r.target_out} engine="PostgreSQL" version={`${r.source.total_rows} rows`} />
              <ResultTable o={r.target_out} other={r.source} engine="Databricks SQL" version={`${r.target_out.total_rows} rows`} />
            </div>
          )}
        </>
      )}
      {q.diagnosis === "data" && (
        <div className="diag data"><b>Diagnosis: data defect, not a translation bug.</b>
          <p>No tiny database makes the two queries disagree ({q.counterexample?.result?.tests} tests), so the translation is sound.
            The difference comes from the migrated data: reconciliation flagged {q.data_tables.join(", ")}.</p></div>
      )}
      {q.diagnosis === "investigating" && <div className="diag"><b>Searching for a minimal counterexample…</b></div>}
      {ce?.found && (
        <div className="diag bad">
          <b>Diagnosis: translation bug. Minimal counterexample: {ce.rows} {ce.rows === 1 ? "row" : "rows"} (shrunk from {ce.rows_before}), found in {ce.tests} tests.</b>
          <div className="dbts">{ce.tables.map((t) => <DbTable key={t.name} t={t} />)}</div>
          <div className="pair">
            <ResultTable o={ce.source} other={ce.target_out} engine="PostgreSQL" version="on the counterexample" />
            <ResultTable o={ce.target_out} other={ce.source} engine="Databricks SQL" version="on the counterexample" />
          </div>
          {ce.fix.causes.map((c) => <div key={c.title} className="cause"><b>Root cause: {c.title}</b><p>{c.why.split("`").map((p, i) => i % 2 ? <code key={i}>{p}</code> : p)}</p></div>)}
          {ce.fix.found && ce.fix.sql && r ? (
            <>
              <p className="small"><b>Verified fix</b> (passes the counterexample and {ce.fix.fresh_tests} fresh tests):</p>
              <SqlDiff before={r.target} after={ce.fix.sql} />
            </>
          ) : <p className="small badc">No verified fix found among {ce.fix.candidates} candidate rewrites. Needs an engineer.</p>}
        </div>
      )}
    </div>
  );
}

export function Migration({ ready }: { ready: boolean }) {
  const [info, setInfo] = useState<Info | null>(null);
  const [faults, setFaults] = useState<string[]>(["lost_batch", "lossy_type", "worker_crash"]);
  const [workers, setWorkers] = useState(6);
  const [state, setState] = useState<State | null>(null);
  const [events, setEvents] = useState<Ev[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [sel, setSel] = useState<string | null>(null);
  const [rate, setRate] = useState<{ now: number; peak: number }>({ now: 0, peak: 0 });
  const es = useRef<EventSource | null>(null);
  const prev = useRef<{ t: number; rows: number } | null>(null);

  useEffect(() => {
    if (!ready) return;
    fetch("/api/migration/info").then((r) => r.json()).then((d) => {
      if (d.error) { setError(d.error); return; }
      setInfo(d);
      if (d.latest) connect(d.latest);
    });
    return () => es.current?.close();
  }, [ready]);

  function connect(run: number) {
    es.current?.close();
    prev.current = null;
    const src = new EventSource(`/api/migrations/${run}/stream`);
    src.onmessage = (m) => {
      const d = JSON.parse(m.data) as { state: State; events: Ev[] };
      setState(d.state);
      if (d.events.length) setEvents((e) => [...e, ...d.events].slice(-300));
      const now = performance.now();
      if (prev.current) {
        const dr = d.state.copied_rows - prev.current.rows, dt = (now - prev.current.t) / 1000;
        if (dt > 0.2) {
          const v = dr / dt;
          setRate((r) => ({ now: v, peak: Math.max(r.peak, v) }));
          prev.current = { t: now, rows: d.state.copied_rows };
        }
      } else prev.current = { t: now, rows: d.state.copied_rows };
      if (d.state.status !== "running") src.close();
    };
    src.onerror = () => src.close();
    es.current = src;
  }

  async function start() {
    setError(null); setEvents([]); setSel(null); setRate({ now: 0, peak: 0 });
    const r = await fetch("/api/migrations", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ faults, workers }) });
    const d = await r.json();
    if (!r.ok) { setError(d.error); return; }
    connect(d.run);
  }

  const totals = useMemo(() => {
    if (!info) return null;
    const v = Object.values(info.source);
    return { rows: v.reduce((a, b) => a + b.rows, 0), bytes: v.reduce((a, b) => a + b.bytes, 0), tables: v.length };
  }, [info]);

  const running = state?.status === "running";
  const jobsTotal = state ? Object.values(state.jobs).reduce((a, b) => a + b, 0) : 0;
  const jobsDone = state ? (state.jobs.done ?? 0) : 0;
  const q = state?.queries ?? [];
  const qDone = q.filter((x) => x.status === "done");
  const qPass = qDone.filter((x) => x.result?.status === "pass" || x.result?.status === "precision").length;
  const qTrans = q.filter((x) => x.diagnosis === "translation");
  const qFixed = qTrans.filter((x) => x.counterexample?.result?.fix.found).length;
  const qData = q.filter((x) => x.diagnosis === "data");
  const dataIssues = state?.tables.filter((t) => t.buckets?.includes("bad")) ?? [];
  const selected = q.find((x) => x.name === sel);

  return (
    <div className="mig">
      <aside className="mig-side">
        <div className="col-h"><h2>Source</h2><span className="muted">PostgreSQL 16 · schema tpch</span></div>
        {info && totals ? (
          <>
            <div className="srcsum"><b>{fmt(totals.rows)}</b> rows · {totals.tables} tables · {gb(totals.bytes)}</div>
            <table className="srct">
              <tbody>{Object.entries(info.source).sort((a, b) => b[1].rows - a[1].rows).map(([t, s]) => (
                <tr key={t}><td className="mono">{t}</td><td className="mono r">{fmt(s.rows)}</td><td className="mono r muted">{gb(s.bytes)}</td></tr>
              ))}</tbody>
            </table>
            <p className="muted small">TPC-H scale factor 1, the standard warehouse benchmark. Target: Spark 4.3 lakehouse (Parquet), ANSI SQL, standing in for Databricks.</p>

            <div className="col-h sm"><h2>Workload</h2><span className="muted">{info.workload.length} queries to migrate</span></div>
            <p className="small muted">{info.workload.filter((w) => w.group === "tpch").length} TPC-H queries plus {info.workload.filter((w) => w.group === "legacy").length} legacy analyst reports. Each one is translated by sqlglot, then run on both engines at full scale.</p>

            <div className="col-h sm"><h2>Inject faults</h2><span className="muted">to prove the checks catch them</span></div>
            {Object.entries(info.faults).map(([k, d]) => (
              <label key={k} className="chk">
                <input type="checkbox" checked={faults.includes(k)} disabled={running}
                  onChange={(e) => setFaults((f) => e.target.checked ? [...f, k] : f.filter((x) => x !== k))} />
                <span>{d}</span>
              </label>
            ))}

            <div className="budget"><label htmlFor="w">Workers</label>
              <input id="w" type="number" min={1} max={12} value={workers} disabled={running} onChange={(e) => setWorkers(Math.max(1, Math.min(12, +e.target.value || 1)))} />
              <span className="muted small">parallel job runners</span></div>
            <button className="btn run" disabled={!ready || running} onClick={start}>{running ? "Migration running…" : state ? "Run migration again" : "Start migration"}</button>
          </>
        ) : <p className="muted">{ready ? "Loading source warehouse…" : "Starting engines…"}</p>}
        {error && <div className="alert">{error}</div>}
      </aside>

      <section className="mig-main">
        {!state ? (
          <div className="mig-empty">
            <h2>Migrate a warehouse, and prove it arrived intact.</h2>
            <ol className="outlist">
              <li><span className="num">1</span><div><b>Copy</b><p>Each table is split into key-range partitions. Parallel workers stream them out of PostgreSQL and write typed Parquet files.</p></div></li>
              <li><span className="num">2</span><div><b>Reconcile</b><p>Both engines hash every row and add up the hashes in 64 buckets. Only buckets that disagree are compared row by row, which pinpoints missing and changed rows without moving the whole table.</p></div></li>
              <li><span className="num">3</span><div><b>Verify the workload</b><p>Every query is translated and run at full scale on both engines.</p></div></li>
              <li><span className="num">4</span><div><b>Diagnose</b><p>A disagreeing query gets a tiny-database search. A minimal counterexample means a translation bug, so it's fixed and re-verified. No counterexample means the data is wrong, and reconciliation says where.</p></div></li>
            </ol>
            <p className="muted small">Jobs run as a dependency graph on a durable queue (SQLite), with leases, retries with backoff, and live state streamed to this page.</p>
          </div>
        ) : (
          <>
            <div className="kpis">
              <Kpi label="Status" value={state.status === "running" ? "Running" : state.status === "done" ? "Complete" : "Finished with failures"} sub={`run #${state.run} · ${state.workers} workers`} />
              <Kpi label="Elapsed" value={`${state.elapsed.toFixed(0)} s`} />
              <Kpi label="Rows migrated" value={fmt(state.copied_rows)} sub={`of ${fmt(state.total_rows)}`} />
              <Kpi label="Copy throughput" value={rate.now > 0 && running ? `${fmt(Math.round(rate.now / 1000))}k rows/s` : rate.peak ? `peak ${fmt(Math.round(rate.peak / 1000))}k/s` : "–"} />
              <Kpi label="Jobs" value={`${jobsDone} / ${jobsTotal}`} sub={`${state.jobs.running ?? 0} running · ${state.jobs.queued ?? 0} queued`} />
              <Kpi label="Retries" value={String(state.retries)} sub={state.jobs.failed ? `${state.jobs.failed} failed` : "all recovered"} />
            </div>

            <div className="verdicts">
              <div className={dataIssues.length ? "v-bad" : state.tables.every((t) => t.reconcile === "done") ? "v-ok" : "v-wait"}>
                <span>Data</span>
                <b>{state.tables.every((t) => t.reconcile === "done") ? (dataIssues.length ? `${dataIssues.length} ${dataIssues.length === 1 ? "table" : "tables"} differ` : "All tables identical") : `${state.tables.filter((t) => t.reconcile === "done").length} / ${state.tables.length} reconciled`}</b>
                <small>{dataIssues.map((t) => t.name).join(", ") || "row hashes match across 64 buckets per table"}</small>
              </div>
              <div className={qTrans.length ? "v-bad" : qDone.length === q.length && q.length ? "v-ok" : "v-wait"}>
                <span>Translation</span>
                <b>{qTrans.length ? `${qTrans.length} bugs · ${qFixed} fixed` : qDone.length === q.length ? "No bugs" : "checking…"}</b>
                <small>{qTrans.map((x) => x.name).join(", ") || "each found bug gets a minimal counterexample"}</small>
              </div>
              <div className={qDone.length === q.length && q.length ? "v-ok" : "v-wait"}>
                <span>Workload</span>
                <b>{qPass} / {q.length} identical</b>
                <small>{qData.length ? `${qData.length} differ because of data: ${qData.map((x) => x.name).join(", ")}` : `${qDone.length} of ${q.length} run at full scale`}</small>
              </div>
            </div>

            <h3 className="sec-h">Tables <span className="muted">copy partitions · rows in target · 64-bucket checksum</span></h3>
            <table className="tt">
              <thead><tr><th>Table</th><th className="r">Source rows</th><th>Copy</th><th className="r">Target rows</th><th>Buckets</th><th>Reconciliation</th></tr></thead>
              <tbody>{state.tables.slice().sort((a, b) => b.rows - a.rows).map((t) => <TableRow key={t.name} t={t} />)}</tbody>
            </table>

            <div className="two-col">
              <div>
                <h3 className="sec-h">Workload <span className="muted">PostgreSQL time / Spark time · click a query</span></h3>
                <div className="qgrid">{q.map((x) => <QueryTile key={x.name} q={x} on={sel === x.name} onClick={() => setSel(sel === x.name ? null : x.name)} />)}</div>
              </div>
              <div>
                <h3 className="sec-h">Workers <span className="muted">live</span></h3>
                <div className="workers">
                  {Array.from({ length: state.workers }, (_, i) => `w${i + 1}`).map((w) => {
                    const a = state.active.find((x) => x.worker === w);
                    return <div key={w} className={`wk ${a ? "busy" : ""}`}><span className="mono">{w}</span><span className="mono small">{a ? a.key : running ? "idle" : "stopped"}</span></div>;
                  })}
                </div>
                <h3 className="sec-h">Event log</h3>
                <div className="log mono">
                  {events.slice(-60).reverse().map((e) => (
                    <div key={e.id} className={`ev ev-${e.type}`}>
                      <span className="muted">{new Date(e.ts * 1000).toLocaleTimeString()}</span>{" "}
                      <span>{e.type.replace("job_", "")}</span>{" "}
                      <span>{String(e.data.key ?? e.data.table ?? "")}</span>{" "}
                      {e.data.worker ? <span className="muted">{String(e.data.worker)}</span> : null}{" "}
                      {e.data.error ? <span className="badc">{String(e.data.error).slice(0, 80)}</span> : null}
                    </div>
                  ))}
                </div>
              </div>
            </div>
            {selected && <QueryDetail q={selected} />}
          </>
        )}
      </section>
    </div>
  );
}
