#!/usr/bin/env python3
"""Council Screen S1: Development Gate Noise Floor & Null-Promotion Replay.

Archived DEVELOPMENT Gate JSONs only. Zero new data contact, zero sealed data.
"""
from __future__ import annotations

import json
import math
from pathlib import Path
import numpy as np
from scipy.stats import t as t_dist

BASE = Path(__file__).resolve().parents[1]
OUT = Path(__file__).resolve().parent / "screen1_results.json"
PANELS = ["facebook_a", "instagram_hm", "reddit_comments_ext", "reddit_submissions_long"]


def extract_split_rels(panel_dict: dict, arm: str = "s2") -> np.ndarray:
    """Return 5 per-origin Gate v1 mean relative error values for S2 or S3."""
    splits = panel_dict["splits"]
    key = f"{arm}_rel"
    vals = []
    for sp in splits:
        if key in sp:
            vals.append(float(sp[key]))
        elif arm.upper() in sp and "rel" in sp[arm.upper()]:
            vals.append(float(sp[arm.upper()]["rel"]))
        else:
            raise KeyError(f"Cannot find {key} in split keys {list(sp.keys())}")
    return np.array(vals, dtype=float)


def main():
    g6 = json.loads((BASE / "round6_meta/final_bench/candidate_frozen_gate_results.json").read_text())

    # Collect archived candidate comparisons against R6 S2
    cands = {}
    r9_abl = BASE / "round9_unified/r9_ablation_gate.json"
    if r9_abl.exists():
        d9 = json.loads(r9_abl.read_text())
        for arm_name, arm_dict in d9.items():
            cands[f"R9_{arm_name}"] = arm_dict
    for name, relpath in [
        ("R9_D_rel_unified", "round9_unified/rel_unified/candidate_frozen_gate_results.json"),
        ("R9_E_two_timescale", "round9_unified/two_timescale/candidate_frozen_gate_results.json"),
        ("R3_baseline", "round3_frozen_gate_results.json"),
        ("R7_astra_bounded", "astra_v3/final_bench/candidate_frozen_gate_results.json"),
        ("R8_opus_drift", "opus_r8/final_bench/candidate_frozen_gate_results.json"),
    ]:
        fp = BASE / relpath
        if fp.exists():
            cands[name] = json.loads(fp.read_text())

    print("=== SCREEN S1: DEVELOPMENT GATE v1 NOISE FLOOR (PAIRED ACROSS 5 ORIGINS) ===")
    t90 = float(t_dist.ppf(0.90, df=4))  # one-sided 90% UB for df=4

    # Check R6 split structure first
    sp0 = g6["facebook_a"]["splits"][0]
    print("R6 split keys:", list(sp0.keys()))

    results = {"t90_df4": t90, "r6_split_sd": {}, "paired_comparisons": {}, "null_replay": {}}

    for pn in PANELS:
        s2_v = extract_split_rels(g6[pn], "s2")
        s3_v = extract_split_rels(g6[pn], "s3")
        base_v = extract_split_rels(g6[pn], "base")
        results["r6_split_sd"][pn] = {
            "s2_splits": s2_v.tolist(),
            "s2_mean": float(s2_v.mean()),
            "s2_sd": float(s2_v.std(ddof=1)),
            "s3_minus_s2_mean": float((s3_v - s2_v).mean()),
            "s3_minus_s2_se": float((s3_v - s2_v).std(ddof=1) / math.sqrt(len(s2_v))),
            "s2_minus_base_mean": float((s2_v - base_v).mean()),
            "s2_minus_base_se": float((s2_v - base_v).std(ddof=1) / math.sqrt(len(s2_v))),
        }

    # Paired SEs across all archived R9 / R7 / R8 / R3 candidates vs R6 S2
    all_diffs_by_panel = {pn: [] for pn in PANELS}
    print(f"\n{'Candidate':<24} | {'Panel':<24} | {'Mean d':>8} | {'SD':>7} | {'SE':>7} | {'NW-SE':>7} | {'90% UB':>8}")
    print("-" * 102)
    for cname, cdict in cands.items():
        results["paired_comparisons"][cname] = {}
        for pn in PANELS:
            if pn not in cdict:
                continue
            r6_v = extract_split_rels(g6[pn], "s2")
            c_v = extract_split_rels(cdict[pn], "s2")
            d = c_v - r6_v
            m = float(d.mean())
            sd = float(d.std(ddof=1))
            se = sd / math.sqrt(len(d))
            # Newey-West lag-1 SE for overlapping origins
            dc = d - m
            g0 = float(np.sum(dc * dc) / len(d))
            g1 = float(np.sum(dc[1:] * dc[:-1]) / len(d)) if len(d) > 1 else 0.0
            nw_var = max(g0 + 2.0 * 0.5 * g1, 0.25 * g0)
            nw_se = math.sqrt(nw_var / (len(d) - 1))
            ub90 = m + t90 * se
            results["paired_comparisons"][cname][pn] = {
                "diffs": d.tolist(),
                "mean": m,
                "sd": sd,
                "se": se,
                "nw_se": nw_se,
                "ub90": ub90,
            }
            if cname.startswith("R9_") or cname in ("R7_astra_bounded", "R8_opus_drift"):
                all_diffs_by_panel[pn].append(d - m)  # centered null differences
            print(f"{cname:<24} | {pn:<24} | {m:+8.4f} | {sd:7.4f} | {se:7.4f} | {nw_se:7.4f} | {ub90:+8.4f}")

    # Summary SE per panel across near-frontier candidates (R7, R8, R9)
    print("\n=== PAIRED SE SUMMARY ACROSS NEAR-FRONTIER CANDIDATES (R7/R8/R9 vs R6 S2) ===")
    se_summary = {}
    for pn in PANELS:
        ses = [results["paired_comparisons"][c][pn]["se"]
               for c in cands if (c.startswith("R9_") or c in ("R7_astra_bounded", "R8_opus_drift"))
               and pn in results["paired_comparisons"][c]]
        nw_ses = [results["paired_comparisons"][c][pn]["nw_se"]
                  for c in cands if (c.startswith("R9_") or c in ("R7_astra_bounded", "R8_opus_drift"))
                  and pn in results["paired_comparisons"][c]]
        se_med = float(np.median(ses))
        se_max = float(np.max(ses))
        nw_med = float(np.median(nw_ses))
        se_summary[pn] = {
            "n_cands": len(ses),
            "median_se": se_med,
            "max_se": se_max,
            "median_nw_se": nw_med,
            "pass_strict_005": se_med <= 0.005,
            "fail_hard_010": se_med > 0.010,
        }
        print(f"  {pn:<24}: median SE = {se_med:.4f} (max {se_max:.4f}), median NW-SE = {nw_med:.4f} "
              f"| <=0.005? {se_med <= 0.005} | >0.010? {se_med > 0.010}")
    results["se_summary"] = se_summary

    # Null-promotion replay: centered paired origin differences, imposing zero true gain.
    # For each of 10,000 draws, pick a candidate's centered 5-origin residual matrix (jointly across 4 panels),
    # apply random sign-flips (Rademacher wild bootstrap preserving cross-panel correlation) AND resample origins.
    # Also simulate an independent null Goal 2 target t-stat (df=4, one-sided 90% CI excluding 0 => 10% nominal).
    rng = np.random.default_rng(20261127)
    near_cands = [c for c in cands if (c.startswith("R9_") or c in ("R7_astra_bounded", "R8_opus_drift"))
                  and all(pn in results["paired_comparisons"][c] for pn in PANELS)]
    mat_list = []
    for c in near_cands:
        M = np.stack([np.array(results["paired_comparisons"][c][pn]["diffs"]) for pn in PANELS], axis=1)  # (5, 4)
        M = M - M.mean(axis=0, keepdims=True)
        mat_list.append(M)

    n_rep = 10000
    pass_gate_ub01 = 0
    pass_gate_mean0 = 0
    pass_full_1eval = 0
    pass_full_2eval = 0
    # Suppose a true-null candidate also has an independent primary endpoint target tested at 90% one-sided (alpha=0.10)
    # and 2 horizon CRPS non-positive checks (short & long, each ~0.5 under null, slightly correlated rho=0.4).
    for _ in range(n_rep):
        def _draw_one():
            M = mat_list[int(rng.integers(0, len(mat_list)))]
            signs = rng.choice([-1.0, 1.0], size=(5, 1))
            idx = rng.integers(0, 5, size=5)
            D = M[idx] * signs  # (5, 4) centered null differences
            means = D.mean(axis=0)
            sds = D.std(axis=0, ddof=1)
            ses = sds / math.sqrt(5.0)
            ub90 = means + t90 * ses
            g_ub = bool(np.all(ub90 <= 0.01))
            g_m0 = bool(np.all(means <= 0.0))
            # Endpoint primary target (one-sided 90% CI excluding 0 => 10% false positive)
            # + 2 horizon CRPS nonpositive checks (short & long, correlated 0.4)
            z_ep = rng.standard_normal()
            z_s = rng.standard_normal()
            z_l = 0.4 * z_s + math.sqrt(1 - 0.16) * rng.standard_normal()
            ep_pass = (z_ep > 1.2816) and (z_s <= 0.0) and (z_l <= 0.0)
            return g_ub, g_m0, (g_ub and ep_pass)

        g1, m1, f1 = _draw_one()
        _, _, f2 = _draw_one()
        pass_gate_ub01 += int(g1)
        pass_gate_mean0 += int(m1)
        pass_full_1eval += int(f1)
        pass_full_2eval += int(f1 or f2)

    results["null_replay"] = {
        "n_rep": n_rep,
        "n_near_cands": len(near_cands),
        "p_gate_ub90_le_001_all4": pass_gate_ub01 / n_rep,
        "p_gate_mean_le_0_all4": pass_gate_mean0 / n_rep,
        "p_full_null_promotion_1eval": pass_full_1eval / n_rep,
        "p_full_null_promotion_2eval": pass_full_2eval / n_rep,
    }
    print("\n=== NULL-PROMOTION REPLAY (CENTERED PAIRED ORIGINS, 10,000 DRAWS) ===")
    for k, v in results["null_replay"].items():
        print(f"  {k}: {v}")

    any_hard_fail = any(v["fail_hard_010"] for v in se_summary.values())
    all_strict = all(v["pass_strict_005"] for v in se_summary.values())
    verdict = "HARD_NO_GO_FREEZE" if any_hard_fail else ("STRICT_GO" if all_strict else "CAUTION_GO")
    results["verdict"] = verdict
    print(f"\n>>> SCREEN S1 VERDICT: {verdict} <<<")
    OUT.write_text(json.dumps(results, indent=2))
    print(f"Saved {OUT}")


if __name__ == "__main__":
    main()
