#!/usr/bin/env python3
"""Full Goal 1 + Goal 2 noninferiority audit for the 12-arm parsimony ablation."""

import json
from pathlib import Path
import numpy as np

BASE = Path(__file__).resolve().parent
G1_PATH = BASE / "parsimony_g1_results.json"
G2_A_PATH = BASE / "parsimony_g2_facebook_reddit.json"
G2_B_PATH = BASE / "parsimony_g2_instagram_reddit.json"
G2_OUT = BASE / "parsimony_g2_results.json"

ARM_META = [
    ("M0_R6", 12, "Round 6 champion"),
    ("P1_no_exit", 11, "lambda_exit=0"),
    ("P2_shared_slope", 11, "b_xi=b_obs=b_T"),
    ("P3_shared_no_exit", 10, "lambda_exit=0 + shared slope"),
    ("P4_m3_9sc", 9, "lambda_exit=0 + beta=0 + shared slope"),
    ("P5_homog_8sc", 8, "lambda_exit=0 + beta=b_xi=b_obs=0"),
    ("P6_minimal_6sc", 6, "P5 + p_abs=0"),
    ("A1_beta0", 11, "beta=0 only"),
    ("A2_svol0", 11, "sigma_vol=0 only"),
    ("A3_s2var", 11, "const persistent vol"),
    ("A5_gauss_innov", 12, "Gaussian innov (-1 pool)"),
    ("A6_analytic_drift", 12, "Analytic Atlas drift (-7 knots)"),
]

PANELS = [
    ("facebook_a", "FB"),
    ("instagram_hm", "IG"),
    ("reddit_comments_ext", "RC"),
    ("reddit_submissions_long", "RS"),
]

RANK_STRATA = ["all", "head_K16", "mid_K16_K2", "outer_K2_K"]
VOL_STRATA = ["vol_low", "vol_mid", "vol_high"]
ALL_STRATA = RANK_STRATA + VOL_STRATA


def load_data():
    g1 = json.load(open(G1_PATH))
    g2a = json.load(open(G2_A_PATH))
    g2b = json.load(open(G2_B_PATH))
    g2 = {
        "n_ens": g2a["n_ens"],
        "arms": g2a["arms"],
        "panels": {},
        "elapsed_sec": g2a.get("elapsed_sec", 0.0) + g2b.get("elapsed_sec", 0.0),
    }
    g2["panels"].update(g2a["panels"])
    g2["panels"].update(g2b["panels"])
    with open(G2_OUT, "w") as f:
        json.dump(g2, f, indent=2)
    return g1, g2


def audit_goal1(g1):
    print("=" * 118)
    print("GOAL 1 SUMMARY (20 paired seeds, medians; EMP = empirical target)")
    print("=" * 118)
    for pn, short in PANELS:
        emp = g1["panels"][pn]["emp"]
        arms = g1["panels"][pn]["arms"]
        tkeys = sorted(emp["turnover"].keys(), key=lambda x: int(x))
        # pick 10, 2nd key (K/64 or K/32), 3rd key (K/16 or K/8), 4th key (K/4)
        k_t10 = "10"
        k_mid = tkeys[1] if len(tkeys) > 1 else tkeys[0]
        k_k4 = tkeys[-2] if len(tkeys) >= 2 else tkeys[-1]
        print(f"\n--- {pn} ({short}) | turnover keys: {tkeys} ---")
        hdr = (
            f"{'Arm':18s} {'sc':>2s} | {'bnd':>5s} {'t10':>5s} {'t_'+k_mid:>6s} {'t_'+k_k4:>6s} "
            f"{'r1':>5s} {'hshr':>5s} {'dep':>6s} {'imm':>5s} {'ret':>5s} {'term':>5s} {'gRho':>6s}"
        )
        print(hdr)
        print("-" * len(hdr))
        print(
            f"{'EMP':18s} {'--':>2s} | "
            f"{emp['boundary_ratio']:5.3f} {emp['turnover'][k_t10]:5.3f} "
            f"{emp['turnover'][k_mid]:6.3f} {emp['turnover'][k_k4]:6.3f} "
            f"{emp['occ_change']['1']:5.3f} {emp['head_share']:5.3f} "
            f"{emp['dep_rate']:6.4f} {emp['dep_imm_cross_frac']:5.3f} "
            f"{emp['dep_return13_frac']:5.3f} {emp['dep_terminal_frac']:5.3f} {emp['gapped_rho']:6.3f}"
        )
        for arm, sc, _ in ARM_META:
            a = arms[arm]["agg"]
            print(
                f"{arm:18s} {sc:2d} | "
                f"{a['boundary_ratio']['median']:5.3f} {a['turnover'][k_t10]['median']:5.3f} "
                f"{a['turnover'][k_mid]['median']:6.3f} {a['turnover'][k_k4]['median']:6.3f} "
                f"{a['occ_change']['1']['median']:5.3f} {a['head_share']['median']:5.3f} "
                f"{a['dep_rate']['median']:6.4f} {a['dep_imm_cross_frac']['median']:5.3f} "
                f"{a['dep_return13_frac']['median']:5.3f} {a['dep_terminal_frac']['median']:5.3f} "
                f"{a['gapped_rho']['median']:6.3f}"
            )


def audit_goal2_detail(g2):
    print("\n" + "=" * 118)
    print("GOAL 2 SUMMARY BY PANEL (5 paired origins, M=39, exact [x_(2), x_(38)])")
    print("=" * 118)
    for pn, short in PANELS:
        p = g2["panels"][pn]
        hs = sorted(p["arms"]["M0_R6"]["by_h"].keys(), key=lambda x: int(x))
        h_short = "4" if "4" in hs else hs[0]
        h_long = hs[-1]
        print(f"\n--- {pn} ({short}) | origins={p['origins']} | horizons={hs} (showing h={h_short} & h={h_long}) ---")
        hdr = (
            f"{'Arm':18s} {'sc':>2s} | "
            f"{'h'+h_short+'_X%':>7s} {'(ub90)':>7s} {'h'+h_short+'_c90':>6s} | "
            f"{'h'+h_long+'_X%':>7s} {'(ub90)':>7s} {'h'+h_long+'_R%':>7s} {'h'+h_long+'_c90':>6s} | "
            f"{'HD_X%':>7s} {'HD_c90':>6s} {'OUT_X%':>7s} {'OUT_c90':>7s} {'VHI_X%':>7s} {'fBr_hd':>6s}"
        )
        print(hdr)
        print("-" * len(hdr))
        for arm, sc, _ in ARM_META:
            bh = p["arms"][arm]["by_h"]
            s_sh = bh[h_short]["strata"]["all"]
            s_lg = bh[h_long]["strata"]["all"]
            s_hd = bh[h_long]["strata"]["head_K16"]
            s_out = bh[h_long]["strata"]["outer_K2_K"]
            s_vhi = bh[h_long]["strata"]["vol_high"]
            fb = bh[h_long]["fbrier_hd"]
            print(
                f"{arm:18s} {sc:2d} | "
                f"{s_sh['x_crps_rel_pct']:+7.2f} {s_sh['x_crps_rel_ub90']:+7.2f} {s_sh['cov90']:6.3f} | "
                f"{s_lg['x_crps_rel_pct']:+7.2f} {s_lg['x_crps_rel_ub90']:+7.2f} {s_lg['lr_crps_rel_pct']:+7.2f} {s_lg['cov90']:6.3f} | "
                f"{s_hd['x_crps_rel_pct']:+7.2f} {s_hd['cov90']:6.3f} "
                f"{s_out['x_crps_rel_pct']:+7.2f} {s_out['cov90']:7.3f} "
                f"{s_vhi['x_crps_rel_pct']:+7.2f} {fb:6.4f}"
            )


def audit_noninferiority(g1, g2):
    print("\n" + "=" * 118)
    print("CROSS-PANEL NONINFERIORITY AUDIT (ALL 17 PANEL x HORIZON CELLS x ALL STRATA)")
    print("=" * 118)
    hdr = (
        f"{'Arm':18s} {'sc':>2s} | "
        f"{'meanX%':>7s} {'maxAll%':>8s} {'maxAllUB':>8s} | "
        f"{'maxRk%':>7s} {'maxRkUB':>8s} {'worstRk':>14s} | "
        f"{'maxVl%':>7s} {'maxVlUB':>8s} | "
        f"{'max|dc90|':>9s} {'max|fBr|':>8s} | {'Opus?':>5s} {'Astra?':>6s}"
    )
    print(hdr)
    print("-" * len(hdr))

    for arm, sc, desc in ARM_META:
        all_x_pcts = []
        max_all_pct, max_all_ub = -999.0, -999.0
        max_rk_pct, max_rk_ub, worst_rk_tag = -999.0, -999.0, ""
        max_vl_pct, max_vl_ub = -999.0, -999.0
        max_abs_dcov = 0.0
        max_abs_fbr = 0.0
        opus_cov_viol = []
        astra_cov_viol = []

        for pn, short in PANELS:
            p = g2["panels"][pn]
            hs = sorted(p["arms"]["M0_R6"]["by_h"].keys(), key=lambda x: int(x))
            for h in hs:
                b0 = p["arms"]["M0_R6"]["by_h"][h]
                ba = p["arms"][arm]["by_h"][h]
                all_x_pcts.append(ba["strata"]["all"]["x_crps_rel_pct"])
                if ba["strata"]["all"]["x_crps_rel_pct"] > max_all_pct:
                    max_all_pct = ba["strata"]["all"]["x_crps_rel_pct"]
                if ba["strata"]["all"]["x_crps_rel_ub90"] > max_all_ub:
                    max_all_ub = ba["strata"]["all"]["x_crps_rel_ub90"]
                fbr_diff = ba["fbrier_hd"] - b0["fbrier_hd"]
                if abs(fbr_diff) > max_abs_fbr:
                    max_abs_fbr = abs(fbr_diff)

                for st in RANK_STRATA:
                    s0 = b0["strata"][st]
                    sa = ba["strata"][st]
                    xp = sa["x_crps_rel_pct"]
                    xub = sa["x_crps_rel_ub90"]
                    lp = sa["lr_crps_rel_pct"]
                    lub = sa["lr_crps_rel_ub90"]
                    # Check both X and logR CRPS for worst rank stratum
                    if xp > max_rk_pct:
                        max_rk_pct = xp
                        worst_rk_tag = f"{short}h{h}:{st[:3]}"
                    if xub > max_rk_ub:
                        max_rk_ub = xub
                    dcov = abs(sa["cov90_diff"])
                    if dcov > max_abs_dcov:
                        max_abs_dcov = dcov
                    # Opus cov90 rule: stay in [0.86, 0.94] wherever M0 is in [0.86, 0.94]
                    if 0.86 <= s0["cov90"] <= 0.94 and not (0.86 <= sa["cov90"] <= 0.94):
                        opus_cov_viol.append(f"{short}h{h}:{st[:3]}({sa['cov90']:.3f})")
                    if dcov > 0.02:
                        astra_cov_viol.append(f"{short}h{h}:{st[:3]}({sa['cov90_diff']:+.3f})")

                for st in VOL_STRATA:
                    s0 = b0["strata"][st]
                    sa = ba["strata"][st]
                    if sa["x_crps_rel_pct"] > max_vl_pct:
                        max_vl_pct = sa["x_crps_rel_pct"]
                    if sa["x_crps_rel_ub90"] > max_vl_ub:
                        max_vl_ub = sa["x_crps_rel_ub90"]
                    dcov = abs(sa["cov90_diff"])
                    if dcov > max_abs_dcov:
                        max_abs_dcov = dcov
                    if 0.86 <= s0["cov90"] <= 0.94 and not (0.86 <= sa["cov90"] <= 0.94):
                        opus_cov_viol.append(f"{short}h{h}:{st}({sa['cov90']:.3f})")
                    if dcov > 0.02:
                        astra_cov_viol.append(f"{short}h{h}:{st}({sa['cov90_diff']:+.3f})")

        # Opus G2 pass: all stratum x horizon X-CRPS 90% UB <= +1.0% AND no cov90 exit from [0.86, 0.94]
        opus_g2 = (max_rk_ub <= 1.0) and (max_vl_ub <= 1.0) and (len(opus_cov_viol) == 0)
        # Astra G2 pass: all stratum x horizon X-CRPS point diff <= +2.0% AND |dcov90| <= 0.02
        astra_g2 = (max_rk_pct <= 2.0) and (max_vl_pct <= 2.0) and (len(astra_cov_viol) == 0)
        print(
            f"{arm:18s} {sc:2d} | "
            f"{np.mean(all_x_pcts):+7.2f} {max_all_pct:+8.2f} {max_all_ub:+8.2f} | "
            f"{max_rk_pct:+7.2f} {max_rk_ub:+8.2f} {worst_rk_tag:>14s} | "
            f"{max_vl_pct:+7.2f} {max_vl_ub:+8.2f} | "
            f"{max_abs_dcov:9.4f} {max_abs_fbr:8.5f} | "
            f"{'PASS' if opus_g2 else 'FAIL':>5s} {'PASS' if astra_g2 else 'FAIL':>6s}"
        )
        if arm != "M0_R6" and (len(opus_cov_viol) <= 4 and len(opus_cov_viol) > 0):
            print(f"    -> Opus cov90 exits: {', '.join(opus_cov_viol)}")
        if arm != "M0_R6" and (len(astra_cov_viol) <= 4 and len(astra_cov_viol) > 0):
            print(f"    -> Astra |dcov|>2pp: {', '.join(astra_cov_viol)}")

    print("\n--- DETAILED CHECK OF TOP CANDIDATES (P1, P2, P3, P4, A1, A5, A6) ---")
    top = ["P1_no_exit", "P2_shared_slope", "P3_shared_no_exit", "P4_m3_9sc", "A1_beta0", "A5_gauss_innov", "A6_analytic_drift"]
    for arm in top:
        print(f"\n[{arm}] cells where X-CRPS UB90 > +1.0% or logR-CRPS UB90 > +1.0% or |dcov90| > 0.015:")
        hits = []
        for pn, short in PANELS:
            p = g2["panels"][pn]
            hs = sorted(p["arms"]["M0_R6"]["by_h"].keys(), key=lambda x: int(x))
            for h in hs:
                ba = p["arms"][arm]["by_h"][h]
                for st in ALL_STRATA:
                    sa = ba["strata"][st]
                    if sa["x_crps_rel_ub90"] > 1.0 or sa["lr_crps_rel_ub90"] > 1.0 or abs(sa["cov90_diff"]) > 0.015:
                        hits.append(
                            f"  {short} h={h:>2s} {st:10s}: X={sa['x_crps_rel_pct']:+.2f}% (UB {sa['x_crps_rel_ub90']:+.2f}%), "
                            f"logR={sa['lr_crps_rel_pct']:+.2f}% (UB {sa['lr_crps_rel_ub90']:+.2f}%), "
                            f"cov90={sa['cov90']:.3f} ({sa['cov90_diff']:+.3f})"
                        )
        if not hits:
            print("  NONE! Every single cell x stratum passes strict <=+1% UB90 and <=1.5pp cov90.")
        else:
            for line in hits[:20]:
                print(line)
            if len(hits) > 20:
                print(f"  ... ({len(hits) - 20} more)")


def audit_params(g1):
    print("\n" + "=" * 118)
    print("ESTIMATED PARAMETERS FOR M0_R6 vs P3_shared_no_exit vs P4_m3_9sc")
    print("=" * 118)
    keys = ["phi", "sigma_eta", "sigma_xi", "sigma_obs", "sigma_vol", "beta", "b_xi", "b_obs", "p_abs0", "p_abs_slope", "lambda_exit", "jump_c"]
    for pn, short in PANELS:
        print(f"\n--- {pn} ({short}) ---")
        for arm in ["M0_R6", "P2_shared_slope", "P3_shared_no_exit", "P4_m3_9sc", "P5_homog_8sc"]:
            pr = g1["panels"][pn]["arms"][arm]["params"]
            vals = "  ".join(f"{k}={pr.get(k, float('nan')):.4f}" for k in keys if k in pr)
            print(f"  {arm:18s}: {vals}")


if __name__ == "__main__":
    g1, g2 = load_data()
    audit_goal1(g1)
    audit_goal2_detail(g2)
    audit_noninferiority(g1, g2)
    audit_params(g1)
