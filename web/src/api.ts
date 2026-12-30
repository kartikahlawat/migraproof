export type Column = { name: string; type: string; pk: boolean; nullable: boolean };
export type Table = { name: string; columns: Column[]; rows: (string | null)[][] };
export type Example = { id: string; sql: string; known_bug: boolean };
export type Output = { columns: string[]; rows: (string | null)[][]; error: string | null; unmatched: number[] };
export type TraceStep = { test: number; arm: string; rows: number; outcome: string };

export type Verdict = {
  status: "refuted" | "no_difference";
  source: string;
  target: string;
  tables: string[];
  search: {
    strategy: string;
    budget: number;
    tests: number;
    arm: string | null;
    seconds: number;
    shrink_seconds?: number;
    trace: TraceStep[];
  };
  precision: [string, string] | null;
  kind?: string;
  kind_text?: string;
  reason?: string;
  counterexample?: { tables: Table[]; rows: number; rows_before: number };
  outputs?: { source: Output; target: Output };
  ran?: { postgres: string; databricks: string };
  fix?: {
    found: boolean;
    sql: string | null;
    regression_checks: number;
    fresh_tests: number;
    candidates_tried: number;
    rejected: { change: string; reason: string }[];
    causes: { id: string; title: string; why: string }[];
    seconds: number;
  };
};

export type Benchmark = {
  real?: {
    queries: number;
    bugs: { query: string; translation: string; rows: number; source_out: string; target_out: string }[];
    precision: string[];
  };
  mutants?: {
    total: number;
    detectable: number;
    strategies: Record<string, { detection_rate: number; detection_rate_killable: number; median_tests_to_detect: number }>;
    by_op: Record<string, Record<string, number>>;
  };
  curve?: { random: number[]; edge: number[]; bandit: number[]; sample: number };
  probe?: { probe: string; verdict: string; why: string; postgres_sql: string; databricks_sql: string; postgres: string; spark: string }[];
};

async function call<T>(path: string, body?: unknown): Promise<T> {
  const res = await fetch(path, body === undefined ? undefined : {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  const data = await res.json().catch(() => ({ error: `HTTP ${res.status}` }));
  if (!res.ok) throw new Error(data.error ?? data.detail?.[0]?.msg ?? `HTTP ${res.status}`);
  return data as T;
}

export const api = {
  health: () => call<{ ready: boolean }>("/api/health"),
  schema: () => call<Table[]>("/api/schema"),
  examples: () => call<Example[]>("/api/examples"),
  translate: (source: string) => call<{ target: string }>("/api/translate", { source }),
  verify: (source: string, target: string, strategy: string, budget: number) =>
    call<Verdict>("/api/verify", { source, target, strategy, budget, fix: true }),
  benchmark: () => call<Benchmark>("/api/benchmark"),
};
