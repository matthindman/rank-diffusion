#!/usr/bin/env python3
"""Paired Goal 1 + Goal 2 check of 2 bonus combined reduced arms:
  - C1_9sc_analytic:   P4_m3_9sc + closed-form Atlas drift (9 sc, -7 drift knots)
  - C2_9sc_pure_param: P4_m3_9sc + closed-form Atlas drift + Gaussian innovations (9 sc, ZERO non-param tables!)
Also prints worst-cell diagnostics for the failing arms (A2, A3, P5, P6).
"""
from __future__ import annotations

import json
import math
import sys
import time
from pathlib import Path
import numpy as np
from scipy.stats import t as t_dist

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "llm_fitting"))
sys.path.insert(0, str(ROOT / "llm_fitting/runs/2026-11-25_common_model"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import common_rankdiff as cr  # noqa: E402
import round3_gold_benchmark as gold  # noqa: E402
import parsimony_fit_helper as pfh  # noqa: E402
import parsimony_ablation_g2 as g2mod  # noqa: E402

BASE = Path(__file__).resolve().parent
G1_PATH = BASE / "parsimony_g1_results.json"
G2_PATH = BASE / "parsimony_g2_results.json"
COMBO_OUT = BASE / "parsimony_combo_results.json"

PANELS = ["facebook_a", "instagram_hm", "reddit_comments_ext", "reddit_submissions_long"]
ALL_STRATA = ("all", "head_K16", "mid_K16_K2", "outer_K2_K", "vol_low", "vol_mid", "vol_high")


def fit_combo_arms(X, R, K, floors=None, spec_b=None):
    """Fit M0_R6, C1_9sc_analytic (P4+A6), and C2_9sc_pure_param (P4+A6+A5)."""
    p_meta_unr = cr.estimate_common(
        X, R, K=K, floors=floors, spec_b=spec_b,
        refine_drift=False, innov_mode="empirical", asymmetry=False, scale_moment="meta",
    )
    p_gauss_unr = cr.estimate_common(
        X, R, K=K, floors=floors, spec_b=spec_b,
        refine_drift=False, innov_mode="gaussian", asymmetry=False, scale_moment="meta",
    )
    w_oct, in_k, _ = pfh._band_weights(X, R, K, floors)
    diag = p_meta_unr.diag
    band_z = np.asarray(diag["band_z"], float)
    band_level = np.asarray(diag["band_level"], float)
    sL2_b = np.asarray(diag["sL2_band"], float)
    vxi_b = np.asarray(diag["vxi_band"], float)
    so2_b = np.asarray(diag["so2_band"], float)
    z_K = float(p_meta_unr.z_K)
    L_K = float(p_meta_unr.L_K)
    dz_b = band_z - z_K

    if p_meta_unr.spec_b_pinned:
        so_floor_b = np.exp(np.clip(p_meta_unr.a_obs_floor + p_meta_unr.b_obs_floor * dz_b, -6.0, 3.0))
        obs_src = np.maximum(so2_b - so_floor_b ** 2, 0.0)
    else:
        obs_src = so2_b

    jump_d = diag.get("jumps", {})
    gap_band = np.asarray(jump_d.get("gap_band", np.zeros_like(band_z)), float) if "gap_band" in jump_d else np.zeros_like(band_z)
    jump_active = bool(p_meta_unr.jump_lam > 0.0 and p_meta_unr.jump_c > 0.0)
    if jump_active:
        assert np.any(np.nan_to_num(gap_band) > 0.0)

    def _apply_p4_analytic(p_base):
        ok_L = in_k & np.isfinite(sL2_b) & (sL2_b > 1e-7) & np.isfinite(band_level)
        sigma_L0 = float(p_base.sigma_L0)
        if ok_L.any():
            c0 = float(np.sum(w_oct[ok_L] * np.log(sL2_b[ok_L])) / max(float(np.sum(w_oct[ok_L])), 1e-12))
            sigma_L0 = float(math.exp(0.5 * c0))
        beta = 0.0

        ok_xi = in_k & np.isfinite(vxi_b) & (vxi_b > 1e-7)
        ok_ob = in_k & np.isfinite(obs_src) & (obs_src > 1e-7)
        a_xi, b_xi = float(p_base.a_xi), float(p_base.b_xi)
        a_obs, b_obs = float(p_base.a_obs), float(p_base.b_obs)
        if ok_xi.any() and ok_ob.any():
            i1, i2 = np.flatnonzero(ok_xi), np.flatnonzero(ok_ob)
            Xm = np.vstack([
                np.column_stack([np.ones(i1.size), np.zeros(i1.size), dz_b[i1]]),
                np.column_stack([np.zeros(i2.size), np.ones(i2.size), dz_b[i2]]),
            ])
            ym = np.concatenate([0.5 * np.log(vxi_b[i1]), 0.5 * np.log(obs_src[i2])])
            wm = np.concatenate([w_oct[i1], w_oct[i2]])
            sw = np.sqrt(wm)
            coef, _, _, _ = np.linalg.lstsq(Xm * sw[:, None], ym * sw, rcond=None)
            a_xi, a_obs, b_T = float(coef[0]), float(coef[1]), float(coef[2])
            b_xi, b_obs = b_T, b_T

        jump_lam = float(p_base.jump_lam)
        jump_c = float(p_base.jump_c)
        if jump_active:
            s_sc_new = cr._jump_scale_of(b_xi, band_z, z_K)
            ok0 = in_k & np.isfinite(gap_band) & np.isfinite(s_sc_new)
            if ok0.any():
                lam_c_new = float(np.sum(w_oct[ok0] * gap_band[ok0]) / max(float(np.sum(w_oct[ok0] * (s_sc_new[ok0] ** 2))), 1e-12))
                jump_c = max(lam_c_new / jump_lam, 0.0)

        jump_var_fn = None
        if jump_lam > 0.0 and jump_c > 0.0:
            def jump_var_fn(z_arr, _lam=jump_lam, _c=jump_c, _b=b_xi, _zk=z_K):
                return _lam * _c * cr._jump_scale_of(_b, z_arr, _zk) ** 2

        dz, dg = cr._closed_form_atlas_drift(
            sigma_L0, beta, L_K, float(p_base.u_lo), float(p_base.u_hi),
            p_base.ladder_obs, p_base.N, jump_var_fn=jump_var_fn,
        )
        return cr.replace(
            p_base,
            sigma_L0=sigma_L0, beta=beta,
            a_xi=a_xi, b_xi=b_xi, a_obs=a_obs, b_obs=b_obs,
            jump_lam=jump_lam, jump_c=jump_c, lam_exit=0.0,
            drift_z=dz, drift_g=dg,
        )

    dz_r, dg_r, _ = cr._refine_drift_smooth(p_meta_unr, p_meta_unr.ladder_obs)
    return {
        "M0_R6": cr.replace(p_meta_unr, drift_z=dz_r, drift_g=dg_r),
        "C1_9sc_analytic": _apply_p4_analytic(p_meta_unr),
        "C2_9sc_pure_param": _apply_p4_analytic(p_gauss_unr),
    }


def main():
    t0 = time.time()
    # Part 1: Worst-cell failure diagnostics from existing 12-arm Goal 2 results
    g2_exist = json.load(open(G2_PATH))
    print("=== WORST-CELL FAILURE DIAGNOSTICS (12-arm run) ===")
    for arm in ["A2_svol0", "A3_s2var", "P5_homog_8sc", "P6_minimal_6sc"]:
        worst = []
        for pn in PANELS:
            p = g2_exist["panels"][pn]
            for h, bh in p["arms"][arm]["by_h"].items():
                for st, sa in bh["strata"].items():
                    worst.append((sa["x_crps_rel_pct"], sa["x_crps_rel_ub90"], sa["cov90"], sa["cov90_diff"], pn, h, st))
        worst.sort(reverse=True)
        print(f"\n[{arm}] Top 5 worst X-CRPS cells:")
        for xp, xub, c90, dc90, pn, h, st in worst[:5]:
            print(f"  {pn:24s} h={h:>2s} {st:10s}: X={xp:+6.2f}% (UB {xub:+6.2f}%), cov90={c90:.3f} ({dc90:+.3f})")

    # Part 2: Run C1_9sc_analytic and C2_9sc_pure_param paired vs M0_R6 on Goal 1 + Goal 2
    n_seeds = 20
    n_ens = 39
    t90 = float(t_dist.ppf(0.90, df=4))
    out = {"g1": {}, "g2": {}}
    arm_names = ["M0_R6", "C1_9sc_analytic", "C2_9sc_pure_param"]

    print("\n=== BONUS COMBINED 9-SCALAR CLOSED-FORM ARMS (GOAL 1 + GOAL 2) ===")
    for pn in PANELS:
        cfg = gold.PANELS[pn]
        data, sb = gold.load_cached(pn)
        X, R, floors, K = data["X"], data["R"], data["floors"], int(data["K"])
        T, N = X.shape

        # Goal 1
        arms_g1 = fit_combo_arms(X, R, K, floors=floors, spec_b=sb if cfg["spec_b"] else None)
        nb = T // cfg["block"]
        start = T - nb * cfg["block"]
        m_blk0 = gold.wmean(X, start, start + cfg["block"], min(cfg["pres"], 0.75))
        with np.errstate(all="ignore"):
            m_all = np.nanmean(X, axis=0)
        fill_v = float(np.nanmin(m_all))
        m_blk0 = np.where(np.isfinite(m_blk0), m_blk0, np.where(np.isfinite(m_all), m_all, fill_v))
        out["g1"][pn] = {}
        for an in arm_names:
            p = arms_g1[an]
            L0_dec = cr.deconvolve_starting_ladder(p, m_blk0, block=cfg["block"], iters=5)
            if an == "M0_R6":
                dz_d, dg_d, _ = cr._refine_drift_smooth(p, L0_dec)
                p = cr.replace(p, drift_z=dz_d, drift_g=dg_d)
            sims = []
            for sd in range(n_seeds):
                Xs, Rs, ids_s = cr.simulate_common_panel(p, L0_dec, T_sim=T, seed=300 + sd, apply_absence=True)
                sims.append(gold.structure_stats(Xs, Rs, K, cfg, ids=ids_s))
            out["g1"][pn][an] = gold._agg_structure_sims(sims)

        # Goal 2
        horizons = cfg["horizons"]
        max_h = max(horizons)
        min_train = 78 if T >= 180 else (36 if T >= 80 else 22)
        origins = np.unique(np.round(np.linspace(min_train, T - max_h - 1, 5)).astype(int)).tolist()
        med_K = np.array([np.nanmedian(X[t, np.isfinite(R[t]) & (R[t] <= K)]) for t in range(T)])
        Xr = X - med_K[:, None]
        A = np.where(np.isfinite(X), np.expm1(np.clip(X, 0.0, 40.0)), 0.0)
        tot_K = np.sum(np.where(np.isfinite(R) & (R <= K), A, 0.0), axis=1)
        S_share = A / np.maximum(tot_K[:, None], 1.0)
        per_origin = {an: [] for an in arm_names}

        for oi, T0 in enumerate(origins):
            X_tr, R_tr, fl_tr = X[:T0], R[:T0], floors[:T0]
            pen = np.where(np.isfinite(R_tr), R_tr, fl_tr[:, None])
            pr = np.mean(pen, axis=0)
            o_pr = np.argsort(pr, kind="stable")
            pr_ord = np.empty(N, dtype=int)
            pr_ord[o_pr] = np.arange(1, N + 1)
            pres_T0 = np.isfinite(X[T0 - 1])
            all_K = np.flatnonzero((pr_ord <= K) & pres_T0)
            head_idx = np.flatnonzero((pr_ord <= K // 16) & pres_T0)
            mid_idx = np.flatnonzero((pr_ord > K // 16) & (pr_ord <= K // 2) & pres_T0)
            outer_idx = np.flatnonzero((pr_ord > K // 2) & (pr_ord <= K) & pres_T0)
            hd_eval_idx = np.flatnonzero((pr_ord <= K // 4) & pres_T0)
            Xc_tr = X_tr - cr._top_k_center(X_tr, R_tr, K)
            with np.errstate(all="ignore"):
                vol_tr = np.nanmedian(np.abs(np.diff(Xc_tr[:, all_K], axis=0)), axis=0)
            vol_tr = np.where(np.isfinite(vol_tr), vol_tr, np.nanmedian(vol_tr))
            q33, q67 = np.quantile(vol_tr, [1.0 / 3.0, 2.0 / 3.0])
            cohorts = {
                "all": all_K, "head_K16": head_idx, "mid_K16_K2": mid_idx, "outer_K2_K": outer_idx,
                "vol_low": all_K[vol_tr <= q33], "vol_mid": all_K[(vol_tr > q33) & (vol_tr <= q67)], "vol_high": all_K[vol_tr > q67],
            }
            Xr_true = {h: Xr[T0 - 1 + h] for h in horizons}
            R_true = {h: R[T0 - 1 + h] for h in horizons}
            S_true = {h: S_share[T0 - 1 + h] for h in horizons}
            S_T0 = S_share[T0 - 1]
            med_T0 = float(med_K[T0 - 1])

            arms_tr = fit_combo_arms(X_tr, R_tr, K, floors=fl_tr, spec_b=sb if cfg["spec_b"] else None)
            for an in arm_names:
                p = arms_tr[an]
                filt = cr.filter_endpoints(X_tr, R_tr, p)
                fc = gold._forecast_exact_single_pass(filt, p, horizons, n_ens=n_ens, seed=9000 + 100 * oi)
                ev = g2mod._eval_origin_arm(fc, filt, p, Xr_true, R_true, S_true, S_T0, med_T0, K, horizons,
                                            cohorts, head_idx, hd_eval_idx, n_ens)
                per_origin[an].append(ev)

        p_out = {"origins": origins, "horizons": horizons, "arms": {}}
        base_orig = per_origin["M0_R6"]
        for an in arm_names:
            a_sum = {"by_h": {}}
            for h in horizons:
                hs = str(h)
                hs_dict = {"strata": {}}
                for sname in ALL_STRATA:
                    s_dict = {}
                    for mkey in ("x_crps", "lr_crps", "cov90"):
                        vals = np.array([per_origin[an][oi][hs]["strata"][sname][mkey] for oi in range(len(origins))])
                        bvals = np.array([base_orig[oi][hs]["strata"][sname][mkey] for oi in range(len(origins))])
                        s_dict[mkey] = float(np.nanmean(vals))
                        if mkey in ("x_crps", "lr_crps"):
                            rel = 100.0 * (vals - bvals) / np.maximum(bvals, 1e-9)
                            se = float(np.nanstd(rel, ddof=1) / math.sqrt(len(origins)))
                            s_dict[f"{mkey}_rel_pct"] = float(np.nanmean(rel))
                            s_dict[f"{mkey}_rel_ub90"] = float(np.nanmean(rel) + t90 * se)
                        else:
                            s_dict["cov90_diff"] = float(np.nanmean(vals - bvals))
                    hs_dict["strata"][sname] = s_dict
                hs_dict["fbrier_hd"] = float(np.mean([per_origin[an][oi][hs]["fbrier_hd"] for oi in range(len(origins))]))
                a_sum["by_h"][hs] = hs_dict
            p_out["arms"][an] = a_sum
        out["g2"][pn] = p_out

        # Compact print per panel
        hl = str(horizons[-1])
        print(f"\n--- {pn} (h_long={hl}) ---")
        for an in arm_names:
            g1a = out["g1"][pn][an]
            sL = p_out["arms"][an]["by_h"][hl]["strata"]
            s4 = p_out["arms"][an]["by_h"]["4"]["strata"]
            print(
                f"  {an:18s} | G1: bnd={g1a['boundary_ratio']['median']:.3f} t10={g1a['turnover']['10']['median']:.3f} "
                f"r1={g1a['occ_change']['1']['median']:.3f} hshr={g1a['head_share']['median']:.3f} dep={g1a['dep_rate']['median']:.4f} "
                f"({g1a['dep_imm_cross_frac']['median']:.3f}/{g1a['dep_return13_frac']['median']:.3f}) | "
                f"G2: h4={s4['all']['x_crps_rel_pct']:+.2f}% hL={sL['all']['x_crps_rel_pct']:+.2f}% "
                f"(HD {sL['head_K16']['x_crps_rel_pct']:+.2f}% OUT {sL['outer_K2_K']['x_crps_rel_pct']:+.2f}%) "
                f"c90={sL['all']['cov90']:.3f} (HD {sL['head_K16']['cov90']:.3f} OUT {sL['outer_K2_K']['cov90']:.3f})"
            )

    # Cross-panel summary for C1 and C2
    print("\n=== CROSS-PANEL NONINFERIORITY SUMMARY FOR C1 & C2 ===")
    for an in ("C1_9sc_analytic", "C2_9sc_pure_param"):
        all_xp = []
        max_all, max_rk, max_vl, max_dc = -999.0, -999.0, -999.0, 0.0
        worst_tag = ""
        for pn in PANELS:
            for h, bh in out["g2"][pn]["arms"][an]["by_h"].items():
                all_xp.append(bh["strata"]["all"]["x_crps_rel_pct"])
                max_all = max(max_all, bh["strata"]["all"]["x_crps_rel_pct"])
                for st in ("all", "head_K16", "mid_K16_K2", "outer_K2_K"):
                    sa = bh["strata"][st]
                    if sa["x_crps_rel_pct"] > max_rk:
                        max_rk = sa["x_crps_rel_pct"]
                        worst_tag = f"{pn[:2].upper()}h{h}:{st[:3]}"
                    max_dc = max(max_dc, abs(sa["cov90_diff"]))
                for st in ("vol_low", "vol_mid", "vol_high"):
                    sa = bh["strata"][st]
                    max_vl = max(max_vl, sa["x_crps_rel_pct"])
                    max_dc = max(max_dc, abs(sa["cov90_diff"]))
        astra_pass = (max_rk <= 2.0) and (max_vl <= 2.0) and (max_dc <= 0.02)
        print(f"  {an:18s}: meanX={np.mean(all_xp):+.2f}%  maxAll={max_all:+.2f}%  maxRk={max_rk:+.2f}% ({worst_tag})  "
              f"maxVl={max_vl:+.2f}%  max|dc90|={max_dc:.4f}  Astra={'PASS' if astra_pass else 'FAIL'}")

    COMBO_OUT.write_text(json.dumps(out, indent=2))
    print(f"\nSaved {COMBO_OUT} ({time.time()-t0:.1f}s)")


if __name__ == "__main__":
    main()
