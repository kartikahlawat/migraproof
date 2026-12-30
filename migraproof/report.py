"""Turn experiment JSON into the headline numbers, a markdown summary and two charts.

    python -m migraproof.report
"""
from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path
from statistics import mean, median

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap  # noqa: E402

RES = Path("results")
STRATS = [("sample", "Client sample data\n(1 run, 300 orders)"), ("random", "Random small tables"),
          ("edge", "Edge-seeded"), ("bandit", "Edge + bandit")]
BLUE, GRAY = "#257de0", "#a3a3a3"
INK, INK2, GRID = "#191919", "#666666", "#e7e7e7"
SEQ = LinearSegmentedColormap.from_list("blue", ["#ffffff", "#cce3fd", "#84b9f3", "#338ced", "#1b64be", "#0e3d7e"])


def _rate(rec, strat):
    if strat == "sample":
        return 1.0 if rec["sample"]["found"] else 0.0
    return mean(1.0 if r["found"] else 0.0 for r in rec[strat])


def summarize():
    rows = json.loads((RES / "phase_c_mutants.json").read_text())
    killable = [r for r in rows if any(_rate(r, s) > 0 for s, _ in STRATS)]
    out = {"mutants": len(rows), "killed_by_any": len(killable), "strategies": {}}
    for s, _ in STRATS:
        rates = [_rate(r, s) for r in rows]
        tests = [t["tests"] for r in rows if s != "sample" for t in r[s] if t["found"]]
        out["strategies"][s] = dict(
            detection_rate=round(mean(rates), 3),
            detection_rate_killable=round(mean(_rate(r, s) for r in killable), 3) if killable else None,
            median_tests_to_detect=median(tests) if tests else (1 if s == "sample" else None),
        )
    by_op = defaultdict(list)
    for r in rows:
        by_op[r["op"]].append(r)
    out["by_op"] = {op: {"n": len(rs), **{s: round(mean(_rate(r, s) for r in rs), 2) for s, _ in STRATS}}
                    for op, rs in sorted(by_op.items())}
    out["never_detected"] = [f"{r['query']}:{r['op']}" for r in rows if r not in killable]
    arms = RES / "bandit_arms.json"
    if arms.exists():
        out["bandit_arms"] = json.loads(arms.read_text())
    (RES / "summary.json").write_text(json.dumps(out, indent=2))
    return rows, out


def chart_rates(out):
    fig, ax = plt.subplots(figsize=(7.2, 3.6), dpi=200)
    labels = [lab for _, lab in STRATS]
    vals = [out["strategies"][s]["detection_rate"] * 100 for s, _ in STRATS]
    colors = [GRAY] + [BLUE] * 3
    y = list(range(len(labels)))[::-1]
    ax.barh(y, vals, color=colors, height=0.55, edgecolor="white", linewidth=2)
    for yi, v in zip(y, vals):
        ax.text(v + 1.2, yi, f"{v:.0f}%", va="center", ha="left", fontsize=10, color=INK, fontweight="bold")
    ax.set_yticks(y, labels, fontsize=9, color=INK)
    ax.set_xlim(0, 108)
    ax.set_xticks([0, 25, 50, 75, 100], ["0%", "25%", "50%", "75%", "100%"], fontsize=8, color=INK2)
    ax.xaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for sp in ("top", "right", "left"):
        ax.spines[sp].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.tick_params(axis="y", length=0)
    ax.set_title(f"Planted translation bugs detected, by test-data strategy (n = {out['mutants']})",
                 fontsize=11, color=INK, loc="left", pad=10)
    fig.text(0.01, 0.01, "One planted bug per mutant, 26 queries. Small tables: 30 tests, mean of 3 seeds. "
             "16 mutants are equivalent (undetectable).", fontsize=7, color=INK2)
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    fig.savefig(RES / "kill_rate.png", facecolor="white")
    plt.close(fig)


def chart_budget(rows):
    """Detection rate if the search were stopped after k tests (anytime curve)."""
    ks = list(range(1, 31))
    series = [("edge", "Edge-seeded", "#257de0"), ("bandit", "Edge + bandit", "#f47230"),
              ("random", "Random small tables", "#00b894")]
    fig, ax = plt.subplots(figsize=(7.2, 3.8), dpi=200)
    for s, lab, col in series:
        ys = [100 * mean(mean(1.0 if (t["found"] and t["tests"] <= k) else 0.0 for t in r[s]) for r in rows) for k in ks]
        ax.plot(ks, ys, color=col, linewidth=2, label=lab)
    base = 100 * mean(1.0 if r["sample"]["found"] else 0.0 for r in rows)
    ax.axhline(base, color=GRAY, linewidth=1.5, linestyle=(0, (4, 3)), label="Client sample data (one full comparison)")
    ax.set_xlim(1, 30)
    ax.set_ylim(0, 70)
    ax.set_xlabel("Tests run per mutant (each test = one tiny database on both engines)", fontsize=8, color=INK2)
    ax.set_yticks([0, 20, 40, 60], ["0%", "20%", "40%", "60%"], fontsize=8, color=INK2)
    ax.set_xticks([1, 5, 10, 15, 20, 25, 30], [1, 5, 10, 15, 20, 25, 30], fontsize=8, color=INK2)
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for sp in ("top", "right", "left"):
        ax.spines[sp].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.tick_params(length=0)
    ax.legend(frameon=False, fontsize=8, loc="lower right", labelcolor=INK)
    ax.set_title(f"Share of {len(rows)} planted bugs detected within k tests", fontsize=11, color=INK, loc="left", pad=10)
    fig.text(0.01, 0.01, "Mean of 3 seeds. 16 of 48 mutants are undetectable by design review (e.g. NULL-safe join on "
             "a primary key), which caps the curve.", fontsize=7, color=INK2)
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    fig.savefig(RES / "detection_vs_budget.png", facecolor="white")
    plt.close(fig)


def chart_ops(out):
    ops = list(out["by_op"])
    data = [[out["by_op"][op][s] * 100 for s, _ in STRATS] for op in ops]
    fig, ax = plt.subplots(figsize=(7.2, 0.32 * len(ops) + 1.4), dpi=200)
    ax.imshow(data, cmap=SEQ, vmin=0, vmax=100, aspect="auto")
    for i, row in enumerate(data):
        for j, v in enumerate(row):
            ax.text(j, i, f"{v:.0f}", ha="center", va="center", fontsize=7.5, color="white" if v > 60 else INK)
    ax.set_xticks(range(len(STRATS)), [lab.split("\n")[0] for _, lab in STRATS], fontsize=8, color=INK)
    ax.xaxis.tick_top()
    ax.set_yticks(range(len(ops)), [f"{op.replace('_', ' ')} (n={out['by_op'][op]['n']})" for op in ops],
                  fontsize=7.5, color=INK)
    ax.tick_params(length=0)
    for sp in ax.spines.values():
        sp.set_visible(False)
    ax.set_title("Detection rate (%) by bug type and strategy", fontsize=11, color=INK, loc="left", pad=22)
    fig.tight_layout()
    fig.savefig(RES / "kill_by_bug_type.png", facecolor="white")
    plt.close(fig)


def markdown(out):
    a = json.loads((RES / "phase_a_real_bugs.json").read_text()) if (RES / "phase_a_real_bugs.json").exists() else []
    lines = ["# MigraProof results", ""]
    if a:
        bugs = [x for x in a if x["bug"]]
        lines += [f"## Real bugs in sqlglot's PostgreSQL to Databricks translations: {len(bugs)} of {len(a)} queries", "",
                  "| Query | Minimal counterexample | PostgreSQL | Databricks (sqlglot) |", "|---|---|---|---|"]
        for x in bugs:
            lines.append(f"| {x['query']} | {x['rows']} row(s) | `{x['source_out']}` | `{x['target_out']}` |")
        prec = [x["query"] for x in a if x.get("precision_warning")]
        if prec:
            lines += ["", f"Precision-only differences (beyond 6 significant digits): {', '.join(prec)}"]
    lines += ["", f"## Planted-bug experiment: {out['mutants']} mutants, {out['killed_by_any']} detectable", "",
              "| Strategy | Detection rate | Rate on detectable mutants | Median tests to detect |", "|---|---|---|---|"]
    for s, lab in STRATS:
        st = out["strategies"][s]
        lines.append(f"| {lab.splitlines()[0]} | {st['detection_rate']:.0%} | "
                     f"{st['detection_rate_killable']:.0%} | {st['median_tests_to_detect']} |")
    if out["never_detected"]:
        lines += ["", "Never detected (likely equivalent mutants): " + ", ".join(out["never_detected"])]
    (RES / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


if __name__ == "__main__":
    rows_, o = summarize()
    chart_rates(o)
    chart_budget(rows_)
    chart_ops(o)
    markdown(o)
    print(json.dumps(o["strategies"], indent=2))
