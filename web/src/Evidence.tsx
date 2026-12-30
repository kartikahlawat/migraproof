import { useEffect, useState } from "react";
import { api, type Benchmark } from "./api";

const STRATS = [
  { id: "sample", label: "Client sample data", note: "one comparison, 300 orders" },
  { id: "random", label: "Random tiny tables", note: "30 tests" },
  { id: "edge", label: "Edge cases", note: "30 tests" },
  { id: "bandit", label: "Edge cases + bandit", note: "30 tests" },
];
const BLUE = "#257de0", GRAY = "#a3a3a3";

function Bars({ b }: { b: NonNullable<Benchmark["mutants"]> }) {
  const W = 640, rowH = 46, left = 190, right = 56, H = STRATS.length * rowH + 28;
  const x = (v: number) => left + (v / 100) * (W - left - right);
  return (
    <svg viewBox={`0 0 ${W} ${H}`} className="chart" role="img" aria-label="Detection rate by strategy">
      {[0, 25, 50, 75, 100].map((t) => (
        <g key={t}>
          <line x1={x(t)} x2={x(t)} y1={0} y2={H - 22} className="gridline" />
          <text x={x(t)} y={H - 6} textAnchor="middle" className="axis">{t}%</text>
        </g>
      ))}
      {STRATS.map((s, i) => {
        const v = b.strategies[s.id].detection_rate_killable * 100, y = i * rowH + 8;
        return (
          <g key={s.id}>
            <title>{`${s.label}: ${v.toFixed(0)}% of ${b.detectable} result-changing bugs`}</title>
            <text x={0} y={y + 14} className="lab">{s.label}</text>
            <text x={0} y={y + 29} className="axis">{s.note}</text>
            <rect x={left} y={y + 4} width={Math.max(0, x(v) - left)} height={24} rx={3} fill={s.id === "sample" ? GRAY : BLUE} />
            <text x={x(v) + 8} y={y + 21} className="val">{v.toFixed(0)}%</text>
          </g>
        );
      })}
    </svg>
  );
}

function Curve({ c }: { c: NonNullable<Benchmark["curve"]> }) {
  const W = 640, H = 260, l = 40, r = 120, t = 12, bt = 34;
  const x = (k: number) => l + ((k - 1) / 29) * (W - l - r);
  const y = (v: number) => t + (1 - v / 70) * (H - t - bt);
  const lines = [
    { id: "edge", label: "Edge cases", col: BLUE },
    { id: "bandit", label: "Edge + bandit", col: "#f47230" },
    { id: "random", label: "Random", col: "#00b894" },
  ] as const;
  const ends = lines.map((s) => ({ ...s, v: c[s.id][29] })).sort((a, b) => b.v - a.v);
  let prev = -Infinity;
  const labelY = ends.map((e) => { const yy = Math.max(y(e.v), prev + 14); prev = yy; return { ...e, yy }; });
  return (
    <svg viewBox={`0 0 ${W} ${H}`} className="chart" role="img" aria-label="Share of planted bugs detected within k tests">
      {[0, 20, 40, 60].map((v) => (
        <g key={v}>
          <line x1={l} x2={W - r} y1={y(v)} y2={y(v)} className="gridline" />
          <text x={l - 8} y={y(v) + 4} textAnchor="end" className="axis">{v}%</text>
        </g>
      ))}
      {[1, 5, 10, 15, 20, 25, 30].map((k) => <text key={k} x={x(k)} y={H - bt + 18} textAnchor="middle" className="axis">{k}</text>)}
      <text x={(l + W - r) / 2} y={H - 2} textAnchor="middle" className="axis">tests run per planted bug</text>
      <line x1={l} x2={W - r} y1={y(c.sample)} y2={y(c.sample)} stroke={GRAY} strokeWidth={1.5} strokeDasharray="5 4" />
      <text x={W - r + 8} y={y(c.sample) + 4} className="axis">client sample {c.sample.toFixed(0)}%</text>
      {lines.map((s) => (
        <g key={s.id}>
          <polyline fill="none" stroke={s.col} strokeWidth={2} points={c[s.id].map((v, i) => `${x(i + 1)},${y(v)}`).join(" ")} />
          {c[s.id].map((v, i) => (
            <circle key={i} cx={x(i + 1)} cy={y(v)} r={7} fill="transparent"><title>{`${s.label}, ${i + 1} tests: ${v}%`}</title></circle>
          ))}
        </g>
      ))}
      {labelY.map((e) => <text key={e.id} x={W - r + 8} y={e.yy + 4} className="lab-s">{e.label} {e.v.toFixed(0)}%</text>)}
    </svg>
  );
}

export function Evidence() {
  const [b, setB] = useState<Benchmark | null>(null);
  const [err, setErr] = useState<string | null>(null);
  useEffect(() => { api.benchmark().then(setB).catch((e) => setErr(e.message)); }, []);
  if (err) return <div className="page"><div className="alert">{err}</div></div>;
  if (!b) return <div className="page muted">Loading…</div>;
  const m = b.mutants, real = b.real, probeDiff = b.probe?.filter((p) => p.verdict !== "SAME") ?? [];
  const s = m?.strategies;
  return (
    <div className="page evidence">
      <header className="ev-head">
        <h2>Does it work? Measured, December 2026.</h2>
        <p className="muted">Benchmark: 26 analytics queries on a 3-table retail schema, translated from PostgreSQL to Databricks SQL by sqlglot 30.40.
          All numbers below come from real runs on both engines.</p>
      </header>

      <div className="stats">
        <div><b>{real?.bugs.length} of {real?.queries}</b><span>sqlglot translations are wrong, each shown by a 1–2 row database</span></div>
        <div><b>{s ? `${Math.round(s.sample.detection_rate_killable * 100)}% → ${Math.round(s.edge.detection_rate_killable * 100)}%` : ""}</b><span>planted bugs caught: client-data comparison vs edge-case search</span></div>
        <div><b>{s?.edge.median_tests_to_detect} tests</b><span>median to catch a planted bug (about 70 ms each)</span></div>
        <div><b>4 of 4</b><span>real bugs repaired automatically, each fix re-verified</span></div>
      </div>

      {real && (
        <section className="ev-sec">
          <h3>1 · Real bugs in an open-source translator</h3>
          <table className="grid wide">
            <thead><tr><th>Query</th><th>sqlglot's Databricks translation</th><th>PostgreSQL</th><th>Databricks</th><th>Rows needed</th></tr></thead>
            <tbody>{real.bugs.map((x) => (
              <tr key={x.query}><td className="mono">{x.query}</td><td className="mono small">{x.translation}</td>
                <td className="mono">{x.source_out}</td><td className="mono hotx">{x.target_out}</td><td className="mono">{x.rows}</td></tr>
            ))}</tbody>
          </table>
          {real.precision.length > 0 && <p className="muted small">Also flagged, not counted as bugs: {real.precision.join(", ")} differ only beyond 6 significant digits.</p>}
        </section>
      )}

      {m && b.curve && (
        <section className="ev-sec two">
          <div>
            <h3>2 · Planted bugs caught, by test-data strategy</h3>
            <p className="muted small">{m.total} copies of correct translations, each with one known bug of {Object.keys(m.by_op).length} types.
              Shown: the {m.detectable} that can change a result. The other {m.total - m.detectable} can't (for example a NULL-safe join on a primary key), checked by hand.</p>
            <Bars b={m} />
          </div>
          <div>
            <h3>3 · How fast: share of all {m.total} caught within k tests</h3>
            <p className="muted small">Mean of 3 seeds. Edge cases pass the client-data line within 2 tests.</p>
            <Curve c={b.curve} />
          </div>
        </section>
      )}

      {m && (
        <section className="ev-sec">
          <h3>4 · By bug type</h3>
          <table className="grid wide heat">
            <thead><tr><th>Planted bug</th><th>n</th>{STRATS.map((x) => <th key={x.id}>{x.label}</th>)}</tr></thead>
            <tbody>{Object.entries(m.by_op).map(([op, r]) => (
              <tr key={op}><td>{op.replace(/_/g, " ")}</td><td className="mono muted">{r.n}</td>
                {STRATS.map((x) => {
                  const v = r[x.id] * 100;
                  return <td key={x.id} className="mono" style={{ background: `rgba(37,125,224,${(v / 100) * 0.92})`, color: v > 60 ? "#fff" : undefined }}>{v.toFixed(0)}%</td>;
                })}
              </tr>
            ))}</tbody>
          </table>
        </section>
      )}

      {b.probe && (
        <section className="ev-sec">
          <h3>5 · Where the dialects differ after translation: {probeDiff.length} of {b.probe.length} probes</h3>
          <table className="grid wide">
            <thead><tr><th>Probe</th><th>PostgreSQL</th><th>Databricks (via sqlglot)</th></tr></thead>
            <tbody>{probeDiff.map((p) => (
              <tr key={p.probe}><td className="mono">{p.probe}</td><td className="mono small">{p.postgres}</td><td className="mono small hotx">{p.spark}</td></tr>
            ))}</tbody>
          </table>
          <p className="muted small">Translated correctly: {b.probe.filter((p) => p.verdict === "SAME").map((p) => p.probe.replace(/_/g, " ")).join(", ")}.</p>
        </section>
      )}

      <section className="ev-sec">
        <h3>How it works</h3>
        <ol className="pipeline">
          <li><b>Analyse</b><span>Parse the source query and collect its constants, divisors, join keys and ORDER BY keys.</span></li>
          <li><b>Generate</b><span>Build tiny test databases (1–4 rows a table) around those values, plus NULLs, zeros, ties and boundaries. Keys and NOT NULL are respected.</span></li>
          <li><b>Run both</b><span>Inline each database as typed VALUES and run the source on PostgreSQL and the translation on Spark. Compare as multisets, keeping ORDER BY semantics.</span></li>
          <li><b>Shrink</b><span>Delta-debug the failing database: drop rows, then simplify values, while it still fails.</span></li>
          <li><b>Repair</b><span>Try dialect rewrites, and keep one only if it passes every counterexample plus a fresh search.</span></li>
        </ol>
        <p className="muted small">Limits: this is bounded search, not proof (VeriEQL, OOPSLA 2024: 96% of non-equivalent query pairs have a counterexample under 3 rows).
          Local Spark stands in for a Databricks SQL warehouse. String sort order depends on the source database's collation.</p>
      </section>
    </div>
  );
}
