import { useEffect, useRef, useState } from "react";
import { api, type Example, type Output, type Table, type Verdict } from "./api";
import { Code, SqlDiff, SqlEditor } from "./sql";

const STRATEGIES = [
  { id: "edge", label: "Edge cases", hint: "Tiny tables built from the query's own constants, plus NULLs, zeros, ties and boundaries" },
  { id: "bandit", label: "Adaptive", hint: "Edge cases, with a bandit learning which kind of trick finds bugs" },
  { id: "random", label: "Random", hint: "Random tiny tables" },
  { id: "sample", label: "Client sample", hint: "One comparison on a realistic 300-order snapshot: what reconciliation does today" },
];

const ARM_LABEL: Record<string, string> = {
  mix: "edge mix", nulls: "NULLs", boundaries: "boundaries", ties: "ties", zeros_signs: "zeros / signs",
  strings: "strings", empty: "empty tables", random: "random",
};

function Cell({ v, hot }: { v: string | null; hot?: boolean }) {
  return <td className={hot ? "hot" : undefined}>{v === null ? <span className="null">NULL</span> : v}</td>;
}

export function DbTable({ t }: { t: Table }) {
  return (
    <div className="dbt">
      <div className="dbt-name"><span>{t.name}</span><span className="muted">{t.rows.length} {t.rows.length === 1 ? "row" : "rows"}</span></div>
      <div className="scroll-x">
        <table className="grid">
          <thead>
            <tr>{t.columns.map((c) => (
              <th key={c.name}>{c.name}{c.pk && <span className="pk">PK</span>}<small>{c.type.toLowerCase()}</small></th>
            ))}</tr>
          </thead>
          <tbody>
            {t.rows.length === 0
              ? <tr><td colSpan={t.columns.length} className="muted">empty table</td></tr>
              : t.rows.map((r, i) => <tr key={i}>{r.map((v, j) => <Cell key={j} v={v} />)}</tr>)}
          </tbody>
        </table>
      </div>
    </div>
  );
}

export function ResultTable({ o, other, engine, version }: { o: Output; other: Output; engine: string; version: string }) {
  const pairs = new Map<number, number>();
  o.unmatched.forEach((ri, k) => { if (k < other.unmatched.length) pairs.set(ri, other.unmatched[k]); });
  return (
    <div className="res">
      <div className="res-head"><b>{engine}</b><span className="muted">{version}</span></div>
      {o.error ? <pre className="err">{o.error}</pre> : (
        <table className="grid">
          <thead><tr><th className="gut" />{o.columns.map((c) => <th key={c}>{c}</th>)}</tr></thead>
          <tbody>
            {o.rows.length === 0 && <tr><td className="gut" /><td colSpan={o.columns.length} className="muted">no rows</td></tr>}
            {o.rows.map((r, i) => {
              const bad = o.unmatched.includes(i);
              const twin = pairs.get(i);
              return (
                <tr key={i} className={bad ? "bad" : undefined}>
                  <td className="gut">{bad ? "≠" : ""}</td>
                  {r.map((v, j) => <Cell key={j} v={v} hot={bad && twin !== undefined && other.rows[twin]?.[j] !== v} />)}
                </tr>
              );
            })}
          </tbody>
        </table>
      )}
    </div>
  );
}

function Trace({ v }: { v: Verdict }) {
  const t = v.search.trace;
  if (!t.length) return null;
  return (
    <div className="trace">
      <div className="trace-cells">
        {t.map((s) => (
          <span key={s.test} className={`tc o-${s.outcome}`}
            title={`Test ${s.test}: ${ARM_LABEL[s.arm] ?? s.arm}, ${s.rows} rows → ${s.outcome === "same" ? "same result" : s.outcome}`} />
        ))}
        {v.status === "no_difference" && <span className="trace-end">{t.length} / {v.search.budget}</span>}
      </div>
      <div className="trace-key muted">
        <span><i className="tc o-same" /> same result</span>
        <span><i className="tc o-rows" /> different</span>
        <span><i className="tc o-precision" /> differs past 6 digits only</span>
        <span><i className="tc o-both_error" /> both raise an error</span>
      </div>
    </div>
  );
}

function Section({ n, title, sub, children }: { n: string; title: string; sub?: string; children: React.ReactNode }) {
  return (
    <section className="osec">
      <div className="osec-h"><span className="num">{n}</span><h3>{title}</h3>{sub && <span className="muted sub">{sub}</span>}</div>
      {children}
    </section>
  );
}

const OUTPUTS = [
  ["A", "Verdict", "Not equivalent, with proof. Or no difference found within the test budget."],
  ["B", "Counterexample", "The smallest database on which the two queries disagree, usually 1 or 2 rows."],
  ["C", "Both results", "What PostgreSQL and Databricks each return on that database, with the differing values marked."],
  ["D", "Root cause", "Which semantic difference between the two dialects explains it."],
  ["E", "Verified fix", "A corrected translation. It's accepted only if it passes every counterexample plus a fresh search."],
];

function Empty() {
  return (
    <div className="empty">
      <p className="lede">Run a check to get five things back:</p>
      <ol className="outlist">
        {OUTPUTS.map(([n, t, d]) => <li key={n}><span className="num">{n}</span><div><b>{t}</b><p>{d}</p></div></li>)}
      </ol>
      <p className="muted small">Each test runs both queries for real, on PostgreSQL 16 and on Spark 4.3 in ANSI mode (the engine behind Databricks SQL).
        Test databases follow the schema's types, primary keys and NOT NULL rules.</p>
    </div>
  );
}

function Running({ started }: { started: number }) {
  const [now, setNow] = useState(Date.now());
  useEffect(() => { const t = setInterval(() => setNow(Date.now()), 100); return () => clearInterval(t); }, []);
  return (
    <div className="running">
      <div className="bar"><span /></div>
      <p>Searching for an input that makes the two queries disagree, then shrinking it and trying fixes…</p>
      <p className="mono muted">{((now - started) / 1000).toFixed(1)} s</p>
    </div>
  );
}

function Result({ v, onApply }: { v: Verdict; onApply: (sql: string) => void }) {
  const strat = STRATEGIES.find((s) => s.id === v.search.strategy)?.label.toLowerCase();
  const [copied, setCopied] = useState(false);
  if (v.status === "no_difference") {
    return (
      <div className="result">
        <Section n="A" title="Verdict">
          <div className="verdict ok">
            <span className="stamp">No difference found</span>
            <p className="big">The queries agreed on all {v.search.tests} test databases.</p>
            <p className="muted">Strategy: {strat}. {v.search.seconds.toFixed(1)} s. This is bounded evidence, not a proof: a bigger budget searches further.</p>
          </div>
          <Trace v={v} />
          {v.precision && (
            <p className="note">Values differed only beyond 6 significant digits (Spark keeps fewer decimal places for division and AVG):
              <code>{v.precision[0]}</code> vs <code>{v.precision[1]}</code></p>
          )}
        </Section>
      </div>
    );
  }
  const ce = v.counterexample!, out = v.outputs!, fix = v.fix;
  return (
    <div className="result">
      <Section n="A" title="Verdict">
        <div className="verdict bad">
          <span className="stamp">Not equivalent</span>
          <p className="big">
            Found on test {v.search.tests} of {v.search.budget}, shrunk from {ce.rows_before} to {ce.rows} {ce.rows === 1 ? "row" : "rows"}.
          </p>
          <p className="muted">{v.kind_text} Search {v.search.seconds.toFixed(1)} s, shrink {v.search.shrink_seconds?.toFixed(1)} s. Strategy: {strat}{v.search.arm && v.search.strategy === "bandit" ? ` (arm: ${ARM_LABEL[v.search.arm]})` : ""}.</p>
        </div>
        <Trace v={v} />
      </Section>

      <Section n="B" title="Counterexample" sub="the smallest database on which they disagree">
        <div className="dbts">{ce.tables.map((t) => <DbTable key={t.name} t={t} />)}</div>
      </Section>

      <Section n="C" title="Both results" sub="on that database">
        <div className="pair">
          <ResultTable o={out.source} other={out.target} engine="PostgreSQL" version="source · 16.2" />
          <ResultTable o={out.target} other={out.source} engine="Databricks SQL" version="target · Spark 4.3, ANSI" />
        </div>
        <details className="ran">
          <summary>Show the exact SQL each engine ran</summary>
          <div className="pair">
            <div><p className="muted small">PostgreSQL</p><Code sql={v.ran!.postgres} /></div>
            <div><p className="muted small">Databricks SQL</p><Code sql={v.ran!.databricks} /></div>
          </div>
        </details>
      </Section>

      <Section n="D" title="Root cause">
        {fix?.causes.length ? fix.causes.map((c) => (
          <div key={c.id} className="cause"><b>{c.title}</b><p>{c.why.split("`").map((p, i) => i % 2 ? <code key={i}>{p}</code> : p)}</p></div>
        )) : <p className="cause">{v.kind_text} No known dialect rule explains it. Inspect the two results above.</p>}
      </Section>

      <Section n="E" title="Verified fix">
        {fix?.found && fix.sql ? (
          <>
            <SqlDiff before={v.target} after={fix.sql} />
            <ul className="checks">
              <li>Passes the counterexample above{fix.regression_checks > 1 ? ` and ${fix.regression_checks - 1} more found while fixing` : ""}</li>
              <li>Passes {fix.fresh_tests} fresh edge-case tests</li>
              <li className="muted">{fix.candidates_tried} candidate {fix.candidates_tried === 1 ? "rewrite" : "rewrites"} tried, {fix.seconds.toFixed(1)} s</li>
            </ul>
            <div className="row">
              <button className="btn" onClick={() => onApply(fix.sql!)}>Use this fix and re-check</button>
              <button className="btn ghost" onClick={() => { navigator.clipboard.writeText(fix.sql!); setCopied(true); setTimeout(() => setCopied(false), 1500); }}>
                {copied ? "Copied" : "Copy SQL"}</button>
            </div>
          </>
        ) : (
          <p className="cause">No verified fix found among {fix?.candidates_tried ?? 0} candidate rewrites. The counterexample above is the test case to hand to an engineer.
            {fix?.rejected.length ? <span className="muted"> Rejected: {fix.rejected.map((r) => `${r.change} (${r.reason})`).join("; ")}.</span> : null}</p>
        )}
      </Section>
    </div>
  );
}

export function Check({ ready }: { ready: boolean }) {
  const [examples, setExamples] = useState<Example[]>([]);
  const [schema, setSchema] = useState<Table[]>([]);
  const [pick, setPick] = useState("");
  const [source, setSource] = useState("");
  const [target, setTarget] = useState("");
  const [targetEdited, setTargetEdited] = useState(false);
  const [strategy, setStrategy] = useState("edge");
  const [budget, setBudget] = useState(40);
  const [busy, setBusy] = useState<number | null>(null);
  const [verdict, setVerdict] = useState<Verdict | null>(null);
  const [error, setError] = useState<string | null>(null);
  const outRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    api.examples().then((ex) => { setExamples(ex); if (ex[0]) load(ex[0]); }).catch((e) => setError(String(e.message)));
    api.schema().then(setSchema).catch(() => undefined);
  }, []);

  async function load(ex: Example) {
    setPick(ex.id); setSource(ex.sql); setVerdict(null); setError(null); setTargetEdited(false);
    try { setTarget((await api.translate(ex.sql)).target); } catch (e) { setError((e as Error).message); }
  }

  async function retranslate() {
    setError(null);
    try { setTarget((await api.translate(source)).target); setTargetEdited(false); } catch (e) { setError((e as Error).message); }
  }

  async function run(tgt = target) {
    if (!source.trim() || !tgt.trim() || busy) return;
    setBusy(Date.now()); setError(null); setVerdict(null);
    try {
      setVerdict(await api.verify(source, tgt, strategy, budget));
      requestAnimationFrame(() => outRef.current?.scrollIntoView({ behavior: "smooth", block: "start" }));
    } catch (e) { setError((e as Error).message); }
    setBusy(null);
  }

  const bugs = examples.filter((e) => e.known_bug), rest = examples.filter((e) => !e.known_bug);

  return (
    <div className="check">
      <div className="col in">
        <div className="col-h"><h2>Input</h2><span className="muted">what you give it</span></div>

        <div className="field">
          <label className="lbl" htmlFor="ex">Load a benchmark query <span className="muted">or type your own below</span></label>
          <select id="ex" value={pick} onChange={(e) => { const ex = examples.find((x) => x.id === e.target.value); if (ex) load(ex); }}>
            {pick === "" && <option value="">custom</option>}
            <optgroup label="sqlglot translates these wrongly">
              {bugs.map((e) => <option key={e.id} value={e.id}>{e.id}</option>)}
            </optgroup>
            <optgroup label="Other benchmark queries">
              {rest.map((e) => <option key={e.id} value={e.id}>{e.id}</option>)}
            </optgroup>
          </select>
        </div>

        <div className="field">
          <div className="lbl"><span className="num">1</span>Source query <span className="tag">PostgreSQL</span></div>
          <SqlEditor label="Source query" value={source} onRun={() => run()} onChange={(v) => { setSource(v); setPick(""); }} />
        </div>

        <div className="field">
          <div className="lbl"><span className="num">2</span>Translated query <span className="tag">Databricks SQL</span>
            <button className="link" onClick={retranslate}>{targetEdited ? "reset to sqlglot's translation" : "re-translate with sqlglot"}</button>
          </div>
          <SqlEditor label="Translated query" value={target} onRun={() => run()} onChange={(v) => { setTarget(v); setTargetEdited(true); }} />
          <p className="hint">Filled in by sqlglot. To check another translation (from Lakebridge, an LLM or by hand), paste it here instead.</p>
        </div>

        <div className="field">
          <div className="lbl"><span className="num">3</span>Schema <span className="muted">test data follows it</span></div>
          <div className="schema">
            {schema.map((t) => (
              <div key={t.name} className="schema-t">
                <b>{t.name}</b>
                <span>{t.columns.map((c, i) => (
                  <span key={c.name} className={c.nullable ? "" : "nn"} title={`${c.type}${c.pk ? ", primary key" : ""}${c.nullable ? "" : ", NOT NULL"}`}>
                    {c.name}{c.pk ? "*" : ""}{i < t.columns.length - 1 ? ", " : ""}</span>))}
                </span>
              </div>
            ))}
          </div>
        </div>

        <div className="field">
          <div className="lbl"><span className="num">4</span>Search</div>
          <div className="seg" role="radiogroup">
            {STRATEGIES.map((s) => (
              <button key={s.id} role="radio" aria-checked={strategy === s.id} className={strategy === s.id ? "on" : ""}
                onClick={() => setStrategy(s.id)}>{s.label}</button>
            ))}
          </div>
          <p className="hint">{STRATEGIES.find((s) => s.id === strategy)?.hint}</p>
          {strategy !== "sample" && (
            <div className="budget">
              <label htmlFor="budget">Up to</label>
              <input id="budget" type="number" min={1} max={300} value={budget} onChange={(e) => setBudget(Math.max(1, Math.min(300, +e.target.value || 1)))} />
              <span className="muted">test databases (about 70 ms each)</span>
            </div>
          )}
        </div>

        <button className="btn run" disabled={!ready || busy !== null} onClick={() => run()}>
          {!ready ? "Starting engines…" : busy ? "Checking…" : "Check equivalence"}<kbd>Ctrl ↵</kbd>
        </button>
      </div>

      <div className="col out" ref={outRef}>
        <div className="col-h"><h2>Output</h2><span className="muted">what you get back</span></div>
        {error && <div className="alert">{error}</div>}
        {busy ? <Running started={busy} /> : verdict
          ? <Result v={verdict} onApply={(sql) => { setTarget(sql); setTargetEdited(true); run(sql); }} />
          : !error && <Empty />}
      </div>
    </div>
  );
}
