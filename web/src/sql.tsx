import { useLayoutEffect, useRef, type ReactNode } from "react";

const KEYWORDS = new Set(
  ("select from where group by order having join left right inner outer full cross on as and or not null is in " +
    "case when then else end distinct limit union all with over partition asc desc nulls first last between like " +
    "ilike cast interval exists div true false using values window rows range preceding following current row")
    .split(" "),
);
const TOKEN = /(--[^\n]*)|('(?:[^']|'')*')|(\b\d+(?:\.\d+)?\b)|([A-Za-z_][A-Za-z_0-9]*)|(\s+)|([\s\S])/g;

export function tokens(sql: string): string[] {
  return sql.match(/\s+|[A-Za-z_][A-Za-z_0-9]*|\d+(?:\.\d+)?|'(?:[^']|'')*'|--[^\n]*|[\s\S]/g) ?? [];
}

export function highlight(sql: string): ReactNode[] {
  const out: ReactNode[] = [];
  let m: RegExpExecArray | null;
  let i = 0;
  TOKEN.lastIndex = 0;
  while ((m = TOKEN.exec(sql))) {
    const [t, comment, str, num, word] = m;
    let cls = "";
    if (comment) cls = "tk-com";
    else if (str) cls = "tk-str";
    else if (num) cls = "tk-num";
    else if (word) {
      if (KEYWORDS.has(word.toLowerCase())) cls = "tk-kw";
      else if (sql[TOKEN.lastIndex] === "(") cls = "tk-fn";
    }
    out.push(cls ? <span key={i++} className={cls}>{t}</span> : t);
  }
  return out;
}

export function Code({ sql }: { sql: string }) {
  return <pre className="code">{highlight(sql)}</pre>;
}

export function SqlEditor({ value, onChange, label, onRun }: {
  value: string; onChange: (v: string) => void; label: string; onRun?: () => void;
}) {
  const ta = useRef<HTMLTextAreaElement>(null);
  const pre = useRef<HTMLPreElement>(null);
  useLayoutEffect(() => {
    if (ta.current && pre.current) ta.current.style.height = `${pre.current.offsetHeight}px`;
  }, [value]);
  return (
    <div className="editor">
      <pre ref={pre} aria-hidden="true" className="editor-hl">{highlight(value)}{value.endsWith("\n") ? " " : ""}{"\n"}</pre>
      <textarea
        ref={ta}
        aria-label={label}
        spellCheck={false}
        value={value}
        onChange={(e) => onChange(e.target.value)}
        onKeyDown={(e) => {
          if (e.key === "Enter" && (e.ctrlKey || e.metaKey)) { e.preventDefault(); onRun?.(); }
          if (e.key === "Tab") {
            e.preventDefault();
            const el = e.currentTarget, s = el.selectionStart;
            onChange(value.slice(0, s) + "  " + value.slice(el.selectionEnd));
            requestAnimationFrame(() => el.setSelectionRange(s + 2, s + 2));
          }
        }}
      />
    </div>
  );
}

/** Token-level diff (LCS) between the translation and its fix. */
export function SqlDiff({ before, after }: { before: string; after: string }) {
  const a = tokens(before), b = tokens(after);
  const n = a.length, m = b.length;
  const L: number[][] = Array.from({ length: n + 1 }, () => new Array(m + 1).fill(0));
  for (let i = n - 1; i >= 0; i--)
    for (let j = m - 1; j >= 0; j--)
      L[i][j] = a[i] === b[j] ? L[i + 1][j + 1] + 1 : Math.max(L[i + 1][j], L[i][j + 1]);
  const parts: { t: string; k: "same" | "del" | "add" }[] = [];
  let i = 0, j = 0;
  while (i < n || j < m) {
    if (i < n && j < m && a[i] === b[j]) { parts.push({ t: a[i], k: "same" }); i++; j++; }
    else if (i < n && (j === m || L[i + 1][j] >= L[i][j + 1])) { parts.push({ t: a[i], k: "del" }); i++; }
    else { parts.push({ t: b[j], k: "add" }); j++; }
  }
  return (
    <pre className="code diff">
      {parts.map((p, k) =>
        p.k === "same" ? <span key={k}>{highlight(p.t)}</span>
          : /^\s+$/.test(p.t) ? (p.k === "add" ? <span key={k}>{p.t}</span> : null)
            : <span key={k} className={p.k === "add" ? "d-add" : "d-del"}>{p.t}</span>,
      )}
    </pre>
  );
}
