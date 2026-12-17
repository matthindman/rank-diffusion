#!/usr/bin/env python3
"""Post-run formatter for the registered Hacker News evaluation (not part of the frozen runner).

Reads out/hn_results.json and out/rival_g1_hacker.json, prints markdown tables:
scores (failures first), Goal 2 relative X-CRPS / log-rank CRPS by arm and horizon,
coverage, point MAE, strata, Goal 1 bands. It computes nothing new from data.
"""
import json
import sys
from pathlib import Path

import numpy as np

OUT = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent / "out"
res = json.loads((OUT / "hn_results.json").read_text())


def f(x, nd=3, pct=False):
    if x is None:
        return "—"
    try:
        x = float(x)
    except (TypeError, ValueError):
        return str(x)
    if not np.isfinite(x):
        return "—"
    return f"{x:+.{nd}f}%" if pct else f"{x:.{nd}f}"


print("## Registered scores (failures first)\n")
sc = res.get("scores", {})
order = sorted(sc.items(), key=lambda kv: (kv[1].get("passed") is True, kv[1].get("passed") is None, kv[0]))
print("| item | verdict | rule | statistic |\n|---|---|---|---|")
for k, v in order:
    p = v.get("passed")
    verdict = "PASS" if p is True else ("FAIL" if p is False else "NOT ADJUDICATED")
    print(f"| {k} | **{verdict}** | {v.get('rule')} | `{json.dumps(v.get('stat'))[:220]}` |")

e4 = res.get("E4")
if e4:
    S = e4["summary"]
    hs = [str(h) for h in e4["horizons"]]
    arms = list(S.keys())
    print("\n## Goal 2: all-cohort X-CRPS relative to P4 (%; + = worse than P4), by horizon\n")
    print("| arm | " + " | ".join(f"h={h}" for h in hs) + " | mean | t90 UB at worst h |")
    print("|---|" + "---:|" * (len(hs) + 2))
    for a in arms:
        rel = [S[a][h]["strata"]["all"].get("x_crps_rel_P4_m3_9sc") for h in hs]
        ub = [S[a][h]["strata"]["all"].get("x_crps_rel_P4_m3_9sc_ub90") for h in hs]
        vals = [r for r in rel if r is not None]
        worst = int(np.argmax(vals)) if vals else None
        print(f"| {a} | " + " | ".join(f(r, 1, True) for r in rel) +
              f" | {f(np.mean(vals), 1, True) if vals else '—'} | {f(ub[worst], 1, True) if worst is not None else '—'} |")
    print("\n## Goal 2: all-cohort log-rank CRPS relative to P4 (%)\n")
    print("| arm | " + " | ".join(f"h={h}" for h in hs) + " |")
    print("|---|" + "---:|" * len(hs))
    for a in arms:
        p4 = [S["P4_m3_9sc"][h]["strata"]["all"].get("lr_crps") for h in hs]
        me = [S[a][h]["strata"]["all"].get("lr_crps") for h in hs]
        rel = [100 * (m / p - 1) if (m is not None and p) else None for m, p in zip(me, p4)]
        print(f"| {a} | " + " | ".join(f(r, 1, True) for r in rel) + " |")
    print("\n## Coverage of the exact 90% interval, all-cohort\n")
    print("| arm | " + " | ".join(f"h={h}" for h in hs) + " |")
    print("|---|" + "---:|" * len(hs))
    for a in arms:
        cv = [S[a][h]["strata"]["all"].get("cov90") for h in hs]
        print(f"| {a} | " + " | ".join(f(c, 3) for c in cv) + " |")
    st0 = S["P4_m3_9sc"][hs[0]]["strata"].keys()
    print("\n## Strata: X-CRPS relative to P4 (%), mean over horizons\n")
    print("| arm | " + " | ".join(st0) + " |")
    print("|---|" + "---:|" * len(st0))
    for a in arms:
        row = []
        for s in st0:
            v = [S[a][h]["strata"][s].get("x_crps_rel_P4_m3_9sc") for h in hs if s in S[a][h]["strata"]]
            v = [x for x in v if x is not None]
            row.append(f(np.mean(v), 1, True) if v else "—")
        print(f"| {a} | " + " | ".join(row) + " |")
    print("\n## P4 coverage by stratum\n")
    print("| stratum | " + " | ".join(f"h={h}" for h in hs) + " |")
    print("|---|" + "---:|" * len(hs))
    for s in st0:
        print(f"| {s} | " + " | ".join(f(S['P4_m3_9sc'][h]['strata'][s].get('cov90'), 3) for h in hs) + " |")
    pm = e4.get("point_mae", {})
    if pm:
        print("\n## Point MAE of X (Kalman analytical for P4/M0; baselines)\n")
        print("| arm | " + " | ".join(f"h={h}" for h in hs) + " |")
        print("|---|" + "---:|" * len(hs))
        for a, v in pm.items():
            print(f"| {a} | " + " | ".join(f(v.get(h), 4) for h in hs) + " |")

e3 = res.get("E3")
if e3:
    print("\n## Goal 1 in-band counts (empirical inside the 20-seed [q05, q95])\n")
    print("| arm | in band |\n|---|---:|")
    for a, n in e3["inband"].items():
        print(f"| {a} | {n} |")
    det = e3["inband_detail"]
    mets = list(next(iter(det.values())).keys())
    print("\n| metric | emp | " + " | ".join(det.keys()) + " |")
    print("|---|---:|" + "---|" * len(det))
    for m in mets:
        emp = next(iter(det.values()))[m]["emp"]
        cells = []
        for a in det:
            c = det[a].get(m, {})
            cells.append(f"{f(c.get('med'))} [{f(c.get('q05'))}, {f(c.get('q95'))}]{' ✓' if c.get('inband') else ''}")
        print(f"| {m} | {f(emp)} | " + " | ".join(cells) + " |")

e5 = res.get("E5")
if e5:
    print("\n## Gate v1 (E5)\n")
    print("```\n" + json.dumps({k: v for k, v in e5.items() if not isinstance(v, (list, dict))}, indent=1) + "\n```")
    for k, v in e5.items():
        if isinstance(v, (list, dict)):
            print(f"- {k}: `{json.dumps(v)[:400]}`")
