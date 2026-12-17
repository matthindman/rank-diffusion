#!/usr/bin/env python3
"""Merge 3-panel Goal 1 & Goal 2 rival JSONs and print complete cross-platform diagnostic tables."""

import json
from pathlib import Path
import numpy as np

BASE = Path(__file__).resolve().parent
PANELS = [
    ("facebook_a", "FB"),
    ("reddit_comments_ext", "RC"),
    ("reddit_submissions_long", "RS"),
]
ARMS = [
    ("M0_R6", 12),
    ("P4_m3_9sc", 9),
    ("R0_rw_raw", 1),
    ("R1_gibrat_core", 6),
    ("R2_ar1_fixedhome", 5),
    ("R3_firm_gabaix", 6),
    ("R4_atlas_smooth", 6),
    ("R5_neutral_wf", 4),
    ("R6_iniguez_flux", 4),
]
STRATA = ["all", "head_K16", "mid_K16_K2", "outer_K2_K", "vol_low", "vol_mid", "vol_high"]


def merge():
    g1a = json.load(open(BASE / "rival_g1_facebook_reddit.json"))
    g1b = json.load(open(BASE / "rival_g1_reddit.json"))
    g1 = {
        "n_seeds": g1a["n_seeds"],
        "arms": g1a["arms"],
        "panels": {
            "facebook_a": g1a["panels"]["facebook_a"],
            "reddit_comments_ext": g1b["panels"]["reddit_comments_ext"],
            "reddit_submissions_long": g1a["panels"]["reddit_submissions_long"],
        },
        "elapsed_sec": round(g1a["elapsed_sec"] + g1b["elapsed_sec"], 1),
    }
    (BASE / "rival_g1_results.json").write_text(json.dumps(g1, indent=2))

    g2a = json.load(open(BASE / "rival_g2_facebook_reddit.json"))
    g2b = json.load(open(BASE / "rival_g2_reddit.json"))
    g2 = {
        "n_ens": g2a["n_ens"],
        "arms": g2a["arms"],
        "panels": {
            "facebook_a": g2a["panels"]["facebook_a"],
            "reddit_comments_ext": g2b["panels"]["reddit_comments_ext"],
            "reddit_submissions_long": g2a["panels"]["reddit_submissions_long"],
        },
        "elapsed_sec": round(g2a["elapsed_sec"] + g2b["elapsed_sec"], 1),
    }
    (BASE / "rival_g2_results.json").write_text(json.dumps(g2, indent=2))
    return g1, g2


def summarize(g1, g2):
    print("=" * 124)
    print("GOAL 1 SUMMARY ACROSS ALL 3 CLEAN DEVELOPMENT PANELS (20 seeds, median [q05, q95])")
    print("=" * 124)
    for pn, sh in PANELS:
        emp = g1["panels"][pn]["emp"]
        arms = g1["panels"][pn]["arms"]
        tkeys = sorted(emp["turnover"].keys(), key=lambda x: int(x))
        k64, k4 = tkeys[1], tkeys[-2]
        print(f"\n--- {pn} ({sh}) | EMP: bnd={emp['boundary_ratio']:.3f} t10={emp['turnover']['10']:.3f} "
              f"k64({k64})={emp['turnover'][k64]:.3f} k4({k4})={emp['turnover'][k4]:.3f} "
              f"r1={emp['occ_change']['1']:.3f} hd={emp['head_share']:.3f} dep={emp['dep_rate']:.4f} "
              f"imm={emp['dep_imm_cross_frac']:.3f} gRho={emp['gapped_rho']:+.3f} ---")
        print(f"{'Arm':18s} {'sc':>2s} | {'bnd [q05,q95]':>18s} | {'t10':>5s} {'k64':>5s} {'k4':>5s} {'k64-k4':>6s} | "
              f"{'r1':>5s} {'hd':>5s} {'dep':>6s} {'imm':>5s} {'maxX':>5s} {'clip40':>6s}")
        print("-" * 124)
        for an, sc in ARMS:
            a = arms[an]["agg"]
            b = a["boundary_ratio"]
            t64 = a["turnover"][k64]["median"]
            t4 = a["turnover"][k4]["median"]
            print(
                f"{an:18s} {sc:2d} | {b['median']:5.3f} [{b['q05']:4.2f},{b['q95']:4.2f}] | "
                f"{a['turnover']['10']['median']:5.3f} {t64:5.3f} {t4:5.3f} {t64 - t4:+6.3f} | "
                f"{a['occ_change']['1']['median']:5.3f} {a['head_share']['median']:5.3f} "
                f"{a['dep_rate']['median']:6.4f} {a['dep_imm_cross_frac']['median']:5.3f} "
                f"{a['max_X']['median']:5.1f} {a['frac_clipped_40']['median']:6.4f}"
            )

    print("\n" + "=" * 124)
    print("GOAL 2 CROSS-PANEL SUMMARY (14 panel x horizon cells x 7 strata = 98 cells, % vs P4_m3_9sc)")
    print("=" * 124)
    print(f"{'Arm':18s} {'sc':>2s} | {'meanX%':>7s} {'meanR%':>7s} {'meanMAE%':>8s} | "
          f"{'maxAllX%':>8s} {'maxRkX%':>8s} {'worstRk':>14s} | {'maxVlX%':>8s} {'worstVl':>14s} | "
          f"{'minC90':>6s} {'maxC90':>6s} {'meanfBr':>7s}")
    print("-" * 124)
    for an, sc in ARMS:
        xs, rs, maes, fbrs = [], [], [], []
        max_all, max_rk, max_vl = -999.0, -999.0, -999.0
        w_rk, w_vl = "", ""
        min_c90, max_c90 = 1.0, 0.0
        for pn, sh in PANELS:
            for h, bh in g2["panels"][pn]["arms"][an]["by_h"].items():
                sa = bh["strata"]["all"]
                xs.append(sa["x_crps_rel_pct"])
                rs.append(sa["lr_crps_rel_pct"])
                maes.append(sa["med_mae_rel_pct"])
                fbrs.append(bh["fbrier_hd"])
                max_all = max(max_all, sa["x_crps_rel_pct"])
                for st in ("all", "head_K16", "mid_K16_K2", "outer_K2_K"):
                    v = bh["strata"][st]
                    if v["x_crps_rel_pct"] > max_rk:
                        max_rk = v["x_crps_rel_pct"]
                        w_rk = f"{sh}h{h}:{st[:3]}"
                    min_c90 = min(min_c90, v["cov90"])
                    max_c90 = max(max_c90, v["cov90"])
                for st in ("vol_low", "vol_mid", "vol_high"):
                    v = bh["strata"][st]
                    if v["x_crps_rel_pct"] > max_vl:
                        max_vl = v["x_crps_rel_pct"]
                        w_vl = f"{sh}h{h}:{st}"
                    min_c90 = min(min_c90, v["cov90"])
                    max_c90 = max(max_c90, v["cov90"])
        print(
            f"{an:18s} {sc:2d} | {np.mean(xs):+7.1f} {np.mean(rs):+7.1f} {np.mean(maes):+8.1f} | "
            f"{max_all:+8.1f} {max_rk:+8.1f} {w_rk:>14s} | {max_vl:+8.1f} {w_vl:>14s} | "
            f"{min_c90:6.3f} {max_c90:6.3f} {np.mean(fbrs):7.4f}"
        )

    print("\n--- PANEL-BY-PANEL GOAL 2 DETAIL (h=1, h=4, h_long) ---")
    for pn, sh in PANELS:
        hs = sorted(g2["panels"][pn]["arms"]["P4_m3_9sc"]["by_h"].keys(), key=lambda x: int(x))
        hl = hs[-1]
        print(f"\n[{pn} ({sh})] h=1, h=4, h={hl} (% vs P4_m3_9sc):")
        print(f"  {'Arm':18s} | {'h1 X%':>7s} {'h1 VLO%':>8s} {'h1 c90':>6s} | {'h4 X%':>7s} {'h4 R%':>7s} {'h4 c90':>6s} | "
              f"{'hL X%':>7s} {'hL HD%':>7s} {'hL OUT%':>7s} {'hL R%':>7s} {'hL c90':>6s} {'hL fBr':>6s}")
        for an, sc in ARMS:
            bh = g2["panels"][pn]["arms"][an]["by_h"]
            s1, s4, sL = bh["1"]["strata"], bh["4"]["strata"], bh[hl]["strata"]
            print(
                f"  {an:18s} | {s1['all']['x_crps_rel_pct']:+7.1f} {s1['vol_low']['x_crps_rel_pct']:+8.1f} {s1['all']['cov90']:6.3f} | "
                f"{s4['all']['x_crps_rel_pct']:+7.1f} {s4['all']['lr_crps_rel_pct']:+7.1f} {s4['all']['cov90']:6.3f} | "
                f"{sL['all']['x_crps_rel_pct']:+7.1f} {sL['head_K16']['x_crps_rel_pct']:+7.1f} {sL['outer_K2_K']['x_crps_rel_pct']:+7.1f} "
                f"{sL['all']['lr_crps_rel_pct']:+7.1f} {sL['all']['cov90']:6.3f} {bh[hl]['fbrier_hd']:6.4f}"
            )


if __name__ == "__main__":
    g1, g2 = merge()
    summarize(g1, g2)
