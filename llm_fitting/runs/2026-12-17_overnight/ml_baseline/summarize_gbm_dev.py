#!/usr/bin/env python3
"""Combine eval_gbm_dev_*.json into the markdown tables of REPORT.md (fork C, 2026-12-17).

    python summarize_gbm_dev.py eval_gbm_dev_A.json [eval_gbm_dev_B.json ...] > tables_gbm_dev.md

Also checks that the re-run M0_R6 / P4_m3_9sc reproduce Suite A's stored means
(round10_council/parsimony_g2_results.json).
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
SUITE_A = ROOT / "llm_fitting/runs/2026-11-25_common_model/round10_council/parsimony_g2_results.json"
PANEL_ORDER = ("facebook_a", "instagram_hm", "reddit_comments_ext", "reddit_submissions_long")
SHORT = {"facebook_a": "FB", "instagram_hm": "IG", "reddit_comments_ext": "RC", "reddit_submissions_long": "RS"}
STRATA = ("all", "head_K16", "mid_K16_K2", "outer_K2_K", "vol_low", "vol_mid", "vol_high")


def fmt_rel(d):
    return f"{d['rel_pct']:+.1f} [{d['lb90']:+.1f}, {d['ub90']:+.1f}]"


def main():
    panels = {}
    for f in sys.argv[1:]:
        r = json.loads(Path(f).read_text())
        for pn, v in r["panels"].items():
            panels[pn] = v
    order = [p for p in PANEL_ORDER if p in panels]
    suite = json.loads(SUITE_A.read_text()) if SUITE_A.exists() else None
    out = []
    P = out.append

    P("### Table 1. All-cohort X-CRPS by panel and horizon (mean of per-origin values) and paired relative differences\n")
    P("Relative differences: mean over origins of 100 (a - b) / b, with one-sided 90% bounds "
      "[mean - t SE, mean + t SE], t = t(0.90, n_origins - 1). Negative = first arm better.\n")
    P("| cell | P4 | M0_R6 | GBM | NC_EMP | GBM vs P4 % | GBM vs M0_R6 % | GBM better (origins) | P4 vs M0_R6 % | NC_EMP vs P4 % |")
    P("|---|---|---|---|---|---|---|---|---|---|")
    cells = []
    for pn in order:
        v = panels[pn]
        s = v["summary"]
        for h in v["horizons"]:
            hs = str(h)
            a = s["arms"]
            g_p4 = s["pairs"]["GBM_vs_P4_m3_9sc"][hs]["all"]["x_crps"]
            g_m0 = s["pairs"]["GBM_vs_M0_R6"][hs]["all"]["x_crps"]
            p4_m0 = s["pairs"]["P4_m3_9sc_vs_M0_R6"][hs]["all"]["x_crps"]
            nc_p4 = s["pairs"]["NC_EMP_vs_P4_m3_9sc"][hs]["all"]["x_crps"]
            cells.append((pn, h, g_p4, g_m0, nc_p4))
            P(f"| {SHORT[pn]} h={h} | {a['P4_m3_9sc'][hs]['all']['x_crps']:.4f} | {a['M0_R6'][hs]['all']['x_crps']:.4f} | "
              f"{a['GBM'][hs]['all']['x_crps']:.4f} | {a['NC_EMP'][hs]['all']['x_crps']:.4f} | {fmt_rel(g_p4)} | {fmt_rel(g_m0)} | "
              f"{g_p4['n_a_better']}/{g_p4['n']} | {fmt_rel(p4_m0)} | {fmt_rel(nc_p4)} |")
    if cells:
        rel = np.array([c[2]["rel_pct"] for c in cells])
        sig_b = sum(c[2]["ub90"] < 0 for c in cells)
        sig_w = sum(c[2]["lb90"] > 0 for c in cells)
        rel0 = np.array([c[3]["rel_pct"] for c in cells])
        P(f"\nAcross the {len(cells)} cells, GBM vs P4: mean {rel.mean():+.2f}%, median {np.median(rel):+.2f}%, "
          f"range {rel.min():+.1f}% to {rel.max():+.1f}%; GBM better in {int(np.sum(rel < 0))} cells; "
          f"bound excludes zero in GBM's favour (UB90 < 0) in {sig_b}, against it (LB90 > 0) in {sig_w}. "
          f"GBM vs M0_R6: mean {rel0.mean():+.2f}%.\n")

    P("### Table 2. GBM vs P4 X-CRPS % by stratum (mean [LB90, UB90])\n")
    P("| cell | " + " | ".join(STRATA) + " |")
    P("|---|" + "---|" * len(STRATA))
    for pn in order:
        v = panels[pn]
        for h in v["horizons"]:
            hs = str(h)
            pr = v["summary"]["pairs"]["GBM_vs_P4_m3_9sc"][hs]
            P(f"| {SHORT[pn]} h={h} | " + " | ".join(fmt_rel(pr[s]["x_crps"]) if np.isfinite(pr[s]["x_crps"]["rel_pct"]) else "n/a"
                                                for s in STRATA) + " |")

    P("\n### Table 3. Exact 90% interval coverage (cov90) by stratum: P4 / GBM / NC_EMP\n")
    P("| cell | " + " | ".join(STRATA) + " |")
    P("|---|" + "---|" * len(STRATA))
    for pn in order:
        v = panels[pn]
        for h in v["horizons"]:
            hs = str(h)
            a = v["summary"]["arms"]
            P(f"| {SHORT[pn]} h={h} | " + " | ".join(
                f"{a['P4_m3_9sc'][hs][s]['cov90']:.3f} / {a['GBM'][hs][s]['cov90']:.3f} / {a['NC_EMP'][hs][s]['cov90']:.3f}"
                for s in STRATA) + " |")

    P("\n### Table 4. Point accuracy, all cohort: MAE of P4's analytic Kalman point, P4's median member, "
      "GBM's median member; GBM median member vs P4 Kalman point %\n")
    P("| cell | P4 Kalman MAE | P4 median-member MAE | M0_R6 Kalman MAE | GBM median-member MAE | NC_EMP median-member MAE | GBM mm vs P4 Kalman % | GBM mm vs P4 mm % |")
    P("|---|---|---|---|---|---|---|---|")
    for pn in order:
        v = panels[pn]
        s = v["summary"]
        for h in v["horizons"]:
            hs = str(h)
            a = s["arms"]
            k = s["pairs"]["GBM_vs_P4_m3_9sc"][hs]["all"]
            P(f"| {SHORT[pn]} h={h} | {a['P4_m3_9sc'][hs]['all']['kal_mae']:.4f} | {a['P4_m3_9sc'][hs]['all']['mm_mae']:.4f} | "
              f"{a['M0_R6'][hs]['all']['kal_mae']:.4f} | {a['GBM'][hs]['all']['mm_mae']:.4f} | {a['NC_EMP'][hs]['all']['mm_mae']:.4f} | "
              f"{fmt_rel(k['kal_mae'])} | {fmt_rel(k['mm_mae'])} |")

    P("\n### Table 5. Reproduction of Suite A (all-cohort X-CRPS mean over origins: this re-run / stored)\n")
    P("| cell | M0_R6 re-run | M0_R6 Suite A | P4 re-run | P4 Suite A | P4 vs M0_R6 % re-run | Suite A |")
    P("|---|---|---|---|---|---|---|")
    for pn in order:
        v = panels[pn]
        s = v["summary"]
        for h in v["horizons"]:
            hs = str(h)
            a = s["arms"]
            if suite and pn in suite["panels"]:
                sa = suite["panels"][pn]["arms"]
                m0s = sa["M0_R6"]["by_h"][hs]["strata"]["all"]["x_crps"]
                p4s = sa["P4_m3_9sc"]["by_h"][hs]["strata"]["all"]["x_crps"]
                rels = sa["P4_m3_9sc"]["by_h"][hs]["strata"]["all"]["x_crps_rel_pct"]
            else:
                m0s = p4s = rels = float("nan")
            P(f"| {SHORT[pn]} h={h} | {a['M0_R6'][hs]['all']['x_crps']:.4f} | {m0s:.4f} | {a['P4_m3_9sc'][hs]['all']['x_crps']:.4f} | "
              f"{p4s:.4f} | {s['pairs']['P4_m3_9sc_vs_M0_R6'][hs]['all']['x_crps']['rel_pct']:+.3f} | {rels:+.3f} |")

    P("\n### Table 6. Wall time per origin (s, mean) and GBM size\n")
    P("| panel | origins | fit P4+M0 (shared) | M0_R6 filter+forecast | P4 filter+forecast | GBM (all horizons) | NC_EMP | GBM n* by horizon (mean over origins) |")
    P("|---|---|---|---|---|---|---|---|")
    for pn in order:
        v = panels[pn]
        t = v["timing"]
        nstar = {h: np.mean([gi[str(h)].get("n_star", np.nan) for gi in v["gbm_info"]]) for h in v["horizons"]}
        P(f"| {SHORT[pn]} | {len(v['origins_used'])} | {np.mean(t['fit_models']):.0f} | {np.mean(t['M0_R6']):.0f} | "
          f"{np.mean(t['P4_m3_9sc']):.0f} | {np.mean(t['GBM']):.0f} | {np.mean(t['NC_EMP']):.1f} | "
          + ", ".join(f"h{h}: {n:.0f}" for h, n in nstar.items()) + " |")
    print("\n".join(out))


if __name__ == "__main__":
    main()
