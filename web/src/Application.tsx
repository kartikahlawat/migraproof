import { useEffect, useRef, useState } from "react";
import type { Output, Table } from "./api";
import { DbTable, ResultTable } from "./Check";
import { Code, SqlDiff } from "./sql";

type Out = Output & { total_rows: number };
type Endpoint = { id: string; path: string; title: string; sql: string; tables: string[]; params: Record<string, unknown>[] };
type Req = { n: number; endpoint: string; path: string; params: Record<string, unknown> };
type Recorded = Req & { sql: string; ms: number; rows: number | null; response: Out; error: string | null };
type Result = Req & {
  target: string; fixed: boolean; ms: number; status: "identical" | "differs"; kind: string; reason: string; golden: Out; response: Out;
};
type Diagnosis = {
  endpoint: string; status: string; cause?: "translation" | "data" | "unexplained"; tests?: number; rows?: number; tables?: Table[];
  source?: Output; target_out?: Output; reason?: string; data_tables?: string[]; reads?: string[];
  fix?: { found: boolean; sql: string | null; fresh_tests: number; causes: { title: string; why: string }[] };
};
type Replay = {
  n: number; label: string; with_fixes: boolean; seconds: number; results: Result[]; diagnoses: Record<string, Diagnosis>;
  lake: { run: number | null; faults: string[]; bad_tables: string[] };
};
type St = {
  phase: string; busy: boolean; message: string | null; progress: { done: number; total: number } | null;
  recorded: { seconds: number; requests: Recorded[] } | null; replays: Replay[]; requests: Req[];
  fixes: Record<string, { rules: string[]; causes: string[] }>;
};

const PHASE: Record<string, string> = {
  recording: "Recording on PostgreSQL", replaying: "Replaying on the lakehouse", diagnosing: "Diagnosing differences",
};

async function post(path: string, body?: unknown) {
  const r = await fetch(path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body ?? {}) });
  const d = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(d.error ?? `HTTP ${r.status}`);
}

function Kpi({ label, value, sub }: { label: string; value: string; sub?: string }) {
  return <div className="kpi"><span>{label}</span><b>{value}</b>{sub && <small>{sub}</small>}</div>;
}

export function Application({ ready }: { ready: boolean }) {
  const [eps, setEps] = useState<Endpoint[]>([]);
  const [st, setSt] = useState<St | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [sel, setSel] = useState<number | null>(null);
  const timer = useRef<number | null>(null);

  useEffect(() => {
    if (!ready) return;
    fetch("/api/app").then((r) => r.json()).then((d) => {
      if (d.error) { setErr(d.error); return; }
      setEps(d.endpoints); setSt(d.state);
      if (d.state.busy) poll();
    });
    return () => { if (timer.current) clearTimeout(timer.current); };
  }, [ready]);

  function poll() {
    fetch("/api/app/state").then((r) => r.json()).then((d: St) => {
      setSt(d);
      if (d.message) setErr(d.message);
      if (d.busy) timer.current = window.setTimeout(poll, 600);
    });
  }

  async function act(path: string, body?: unknown) {
    setErr(null);
    try { await post(path, body); poll(); } catch (e) { setErr((e as Error).message); }
  }

  const busy = !!st?.busy;
  const last = st?.replays[st.replays.length - 1];
  const first = st?.replays[0];
  const recorded = st?.recorded;
  const byEp = Object.fromEntries(eps.map((e) => [e.id, e]));
  const reqs = st?.requests ?? [];

  // verdict numbers for the latest replay
  const identical = last ? last.results.filter((r) => r.status === "identical").length : 0;
  const diags = last ? Object.values(last.diagnoses) : [];
  const allDiags: Record<string, Diagnosis> = {};
  st?.replays.forEach((rp) => Object.entries(rp.diagnoses).forEach(([k, d]) => { if (!allDiags[k] || d.cause) allDiags[k] = d; }));
  const transEps = Object.values(allDiags).filter((d) => d.cause === "translation");
  const dataEps = diags.filter((d) => d.cause === "data");
  const fixedCount = Object.keys(st?.fixes ?? {}).length;
  const avg = (xs: number[]) => (xs.length ? Math.round(xs.reduce((a, b) => a + b, 0) / xs.length) : 0);

  const selReq = sel !== null ? reqs[sel] : null;

  return (
    <div className="mig">
      <aside className="mig-side">
        <div className="col-h"><h2>Application</h2><span className="muted">the client's app</span></div>
        <p className="appname"><b>Order Insights API</b></p>
        <p className="small muted">An existing application written against PostgreSQL. Its {eps.length} endpoints read the same 1.76 GB TPC-H warehouse
          that the migration moves. Each is called with real parameters: {reqs.length} requests in all.</p>
        <div className="dbswitch">
          <span className="muted small">DATABASE =</span>
          <span className={`sw ${!last || busy && st?.phase === "recording" ? "on" : ""}`}>postgresql</span>
          <span className="muted">→</span>
          <span className={`sw ${last && !(busy && st?.phase === "recording") ? "on" : ""}`}>lakehouse</span>
        </div>
        <p className="small muted">Only the connection changes. Same code, same requests.</p>

        <div className="steps">
          <div className={`step ${recorded ? "done" : ""}`}>
            <span className="num">1</span>
            <div><b>Before migration</b><p className="small muted">Call every endpoint on PostgreSQL and keep each response as the golden answer.</p>
              <button className="btn" disabled={!ready || busy} onClick={() => act("/api/app/record")}>{recorded ? "Record again" : "Record on PostgreSQL"}</button></div>
          </div>
          <div className={`step ${first ? "done" : ""}`}>
            <span className="num">2</span>
            <div><b>After migration</b><p className="small muted">Switch to the lakehouse, replay the same requests with the code as sqlglot translated it, and compare every response.</p>
              <button className="btn" disabled={!ready || busy || !recorded} onClick={() => act("/api/app/replay", { with_fixes: false })}>Replay on lakehouse</button></div>
          </div>
          <div className={`step ${last?.with_fixes ? "done" : ""}`}>
            <span className="num">3</span>
            <div><b>Apply verified fixes</b><p className="small muted">Patch the endpoints whose translation was proven wrong, then replay everything again.</p>
              <button className="btn" disabled={!ready || busy || !fixedCount} onClick={() => act("/api/app/replay", { with_fixes: true })}>Apply {fixedCount || ""} fixes and replay</button></div>
          </div>
        </div>
        {busy && st?.progress && (
          <div className="busy small"><span className="spin" />{PHASE[st.phase] ?? st.phase}: {st.progress.done} / {st.progress.total}</div>
        )}
        {err && <div className="alert">{err}</div>}
      </aside>

      <section className="mig-main">
        {!recorded ? (
          <div className="mig-empty">
            <h2>Prove the application behaves the same after the migration.</h2>
            <ol className="outlist">
              <li><span className="num">1</span><div><b>Record</b><p>Before the migration, every endpoint is called on PostgreSQL. The responses are the golden answers.</p></div></li>
              <li><span className="num">2</span><div><b>Replay</b><p>After the migration, the app's database connection points at the lakehouse. The same requests are replayed and every response is compared with its golden answer.</p></div></li>
              <li><span className="num">3</span><div><b>Diagnose</b><p>A different response is either a translation bug (proven with a tiny counterexample and fixed) or a data difference (pinpointed by reconciliation).</p></div></li>
            </ol>
            <h3 className="sec-h">Endpoints</h3>
            <table className="tt"><tbody>{eps.map((e) => (
              <tr key={e.id}><td className="mono">{e.path}</td><td className="small">{e.title}</td><td className="small muted mono">{e.tables.join(", ")}</td></tr>
            ))}</tbody></table>
          </div>
        ) : (
          <>
            <div className="kpis">
              <Kpi label="Requests" value={String(reqs.length)} sub={`${eps.length} endpoints`} />
              <Kpi label="Identical" value={last ? `${identical} / ${reqs.length}` : "–"} sub={last ? last.label : "not replayed yet"} />
              <Kpi label="Translation bugs" value={String(transEps.length)} sub={`${fixedCount} fixed and verified`} />
              <Kpi label="Data differences" value={last ? String(dataEps.length) : "–"} sub={last?.lake.bad_tables.length ? `in ${last.lake.bad_tables.join(", ")}` : "endpoints"} />
              <Kpi label="PostgreSQL" value={`${avg(recorded.requests.map((r) => r.ms))} ms`} sub="avg response" />
              <Kpi label="Lakehouse" value={last ? `${avg(last.results.map((r) => r.ms))} ms` : "–"} sub="avg response" />
            </div>

            {last && (
              <div className={`appverdict ${identical === reqs.length ? "v-ok" : "v-bad"}`}>
                {identical === reqs.length
                  ? <b>All {reqs.length} responses identical. The application behaves the same on the lakehouse.</b>
                  : <b>{reqs.length - identical} of {reqs.length} responses differ.{" "}
                    {diags.some((d) => d.cause === "translation") ? "Some are translation bugs (fixable). " : ""}
                    {dataEps.length ? `${dataEps.length} endpoint${dataEps.length > 1 ? "s differ" : " differs"} because the migrated data differs.` : ""}</b>}
                <small>Lakehouse data from migration run #{last.lake.run}{last.lake.faults.length ? ` (faults injected: ${last.lake.faults.join(", ")})` : " (no faults)"}</small>
              </div>
            )}

            <h3 className="sec-h">Requests <span className="muted">golden response on PostgreSQL vs each replay · click a row</span></h3>
            <table className="tt reqt">
              <thead><tr><th>Request</th><th className="r">PostgreSQL</th>
                {st!.replays.map((rp) => <th key={rp.n}>Replay {rp.n}<span className="muted small"> · {rp.with_fixes ? "with fixes" : "as translated"}</span></th>)}
                <th>Diagnosis</th></tr></thead>
              <tbody>{reqs.map((r, i) => {
                const rec = recorded.requests[i];
                const d = last?.diagnoses[r.endpoint] ?? allDiags[r.endpoint];
                const lastRes = last?.results[i];
                return (
                  <tr key={r.n} className={`${sel === i ? "on" : ""} click`} onClick={() => setSel(sel === i ? null : i)}>
                    <td className="mono">{r.path}</td>
                    <td className="mono r muted">{rec.ms} ms · {rec.rows} rows</td>
                    {st!.replays.map((rp) => {
                      const x = rp.results[i];
                      return <td key={rp.n} className="mono small">{x.status === "identical"
                        ? <span className="okc">✓ identical</span> : <span className="badc">✗ differs</span>}
                        <span className="muted"> {x.ms} ms</span>{x.fixed && <span className="tag">fixed</span>}</td>;
                    })}
                    <td className="small">{lastRes?.status === "differs" && d ? (
                      d.status === "running" ? <span className="muted">searching…</span>
                        : d.cause === "translation" ? <span className="badc">translation bug{d.fix?.found ? " · fix verified" : ""}</span>
                          : d.cause === "data" ? <span className="warnc">data differs ({d.data_tables?.join(", ")})</span>
                            : <span className="muted">unexplained</span>)
                      : lastRes?.status === "identical" && lastRes.fixed ? <span className="okc">fixed: {st!.fixes[r.endpoint]?.causes.join(", ")}</span> : null}</td>
                  </tr>
                );
              })}</tbody>
            </table>

            {selReq && <RequestDetail ep={byEp[selReq.endpoint]} rec={recorded.requests[selReq.n]} replays={st!.replays} diag={allDiags[selReq.endpoint]} />}
          </>
        )}
      </section>
    </div>
  );
}

function RequestDetail({ ep, rec, replays, diag }: { ep: Endpoint; rec: Recorded; replays: Replay[]; diag?: Diagnosis }) {
  const last = replays[replays.length - 1];
  const res = last?.results[rec.n];
  const firstRes = replays[0]?.results[rec.n];
  return (
    <div className="qdetail">
      <div className="qd-h"><h3 className="mono">{rec.path}</h3><span className="muted small">{ep.title} · reads {ep.tables.join(", ")}</span></div>
      <div className="pair">
        <div><p className="muted small">Application code, PostgreSQL (before)</p><Code sql={rec.sql} /></div>
        <div><p className="muted small">Application code, lakehouse ({res?.fixed ? "translated, then fixed" : "sqlglot translation"})</p>
          {res ? (res.fixed && firstRes ? <SqlDiff before={firstRes.target} after={res.target} /> : <Code sql={res.target} />) : <p className="muted">not replayed yet</p>}</div>
      </div>
      {res ? (
        <>
          <p className="small"><b>Response:</b> {res.status === "identical" ? <span className="okc">identical to the golden response.</span> : <span className="badc">{res.reason}</span>}</p>
          <div className="pair">
            <ResultTable o={res.golden} other={res.response} engine="Before: PostgreSQL" version={`golden · ${res.golden.total_rows} rows · ${rec.ms} ms`} />
            <ResultTable o={res.response} other={res.golden} engine="After: lakehouse" version={`replay ${last.n} · ${res.response.total_rows} rows · ${res.ms} ms`} />
          </div>
        </>
      ) : (
        <ResultTable o={rec.response} other={rec.response} engine="Before: PostgreSQL" version={`golden · ${rec.rows} rows · ${rec.ms} ms`} />
      )}
      {diag?.cause === "data" && (
        <div className="diag data"><b>Diagnosis: the data differs, not the code.</b>
          <p>No tiny database makes the PostgreSQL and lakehouse versions of this endpoint disagree ({diag.tests} tests), so the translated code is correct.
            The response differs because the migrated {diag.data_tables?.join(", ")} data differs from the source: see that table's reconciliation on the Live migration tab.</p></div>
      )}
      {diag?.cause === "translation" && diag.tables && (
        <div className="diag bad">
          <b>Diagnosis: translation bug. Minimal counterexample: {diag.rows} {diag.rows === 1 ? "row" : "rows"}, found in {diag.tests} tests.</b>
          <div className="dbts">{diag.tables.map((t) => <DbTable key={t.name} t={t} />)}</div>
          <div className="pair">
            <ResultTable o={diag.source!} other={diag.target_out!} engine="PostgreSQL" version="on the counterexample" />
            <ResultTable o={diag.target_out!} other={diag.source!} engine="Lakehouse" version="on the counterexample" />
          </div>
          {diag.fix?.causes.map((c) => <div key={c.title} className="cause"><b>Root cause: {c.title}</b><p>{c.why.split("`").map((p, i) => i % 2 ? <code key={i}>{p}</code> : p)}</p></div>)}
          {diag.fix?.found ? <p className="small okc">Verified fix found (passes the counterexample and {diag.fix.fresh_tests} fresh tests). Use step 3 to apply it to the application.</p>
            : <p className="small badc">No verified fix found. Needs an engineer.</p>}
        </div>
      )}
      {diag?.cause === "unexplained" && <div className="diag"><b>No counterexample and no data defect found.</b> Needs an engineer.</div>}
    </div>
  );
}
