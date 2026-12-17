#!/usr/bin/env python3
"""Goal 2 (5 paired origins x M=39, stratified by permanent rank & volatility tercile)
Parsimony & Mechanism Ablation across all 4 DEVELOPMENT panels."""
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

OUT = Path(__file__).resolve().parent / "parsimony_g2_results.json"


def _coarsen_log_rank(R_arr: np.ndarray, K: int) -> np.ndarray:
    """Coarsened log-rank: log(R) when observed and <= K, else log(K + 1)."""
    return np.where(np.isfinite(R_arr) & (R_arr <= K), np.log(np.maximum(R_arr, 1.0)), math.log(K + 1.0))


def _eval_origin_arm(
    fc: dict, filt: dict, p: cr.CommonParams,
    Xr_true: np.ndarray, R_true: np.ndarray, S_true: np.ndarray, S_T0: np.ndarray,
    med_T0: float, K: int, horizons: list[int],
    cohorts: dict[str, np.ndarray], hd_idx: np.ndarray, hd_eval_idx: np.ndarray,
    n_ens: int,
) -> dict:
    """Score overall + rank-stratified (Head<=K/16, Mid K/16..K/2, Outer K/2..K) + vol-tercile metrics."""
    out = {}
    for h in horizons:
        X_ens = fc[h]["X_cond"]
        R_ens = fc[h]["R"]
        S_ens = fc[h]["S"]
        lr_ens = _coarsen_log_rank(R_ens, K)
        lr_true = _coarsen_log_rank(R_true[h], K)
        kal_pt = gold._analytical_kalman_point(filt, p, h, med_T0)

        h_res = {"strata": {}}
        for sname, idx in cohorts.items():
            # X CRPS & exact [x_(2), x_(38)] cov90 on truth-observed entities in stratum
            obs_x = np.isfinite(Xr_true[h][idx])
            ix_x = idx[obs_x]
            if ix_x.size >= 10:
                yt = Xr_true[h][ix_x]
                ens_x = X_ens[ix_x]
                xc = float(np.mean(gold.fair_ensemble_crps(yt, ens_x)))
                es = np.sort(ens_x, axis=1)
                lo, hi = es[:, 1], es[:, n_ens - 2]
                cov90 = float(np.mean((yt >= lo) & (yt <= hi)))
                width = float(np.mean(hi - lo))
                lo_miss = float(np.mean(yt < lo))
                hi_miss = float(np.mean(yt > hi))
                med_err = float(np.median(es[:, n_ens // 2] - yt))
                kmae = float(np.mean(np.abs(kal_pt[ix_x] - yt)))
            else:
                xc = cov90 = width = lo_miss = hi_miss = med_err = kmae = float("nan")

            # logR CRPS retains absent/outside-K outcomes!
            if idx.size >= 10:
                lrc = float(np.mean(gold.fair_ensemble_crps(lr_true[idx], lr_ens[idx])))
            else:
                lrc = float("nan")

            h_res["strata"][sname] = dict(
                x_crps=xc, lr_crps=lrc, cov90=cov90, width=width,
                lo_miss=lo_miss, hi_miss=hi_miss, med_err=med_err, kal_mae=kmae,
            )

        # Fair head Brier (top-K/16 retention among top-K/4)
        y_hd = (np.isfinite(R_true[h][hd_eval_idx]) & (R_true[h][hd_eval_idx] <= (K // 16))).astype(float)
        p_hd = np.mean(np.isfinite(R_ens[hd_eval_idx]) & (R_ens[hd_eval_idx] <= (K // 16)), axis=1)
        h_res["fbrier_hd"] = gold.fair_brier(y_hd, p_hd, n_ens)

        # Head share shift (top-K/16) MAE ppm & corr
        ds_true = S_true[h][hd_idx] - S_T0[hd_idx]
        ds_pred = np.mean(S_ens[hd_idx], axis=1) - S_T0[hd_idx]
        h_res["share_hd_mae_ppm"] = float(np.mean(np.abs(ds_pred - ds_true)) * 1e6)
        if np.std(ds_true) > 1e-12 and np.std(ds_pred) > 1e-12:
            h_res["share_hd_corr"] = float(np.corrcoef(ds_pred, ds_true)[0, 1])
        else:
            h_res["share_hd_corr"] = 0.0
        out[str(h)] = h_res
    return out


def main():
    t0 = time.time()
    n_ens = 39
    t90 = float(t_dist.ppf(0.90, df=4))
    sel_panels = list(gold.PANELS.keys())
    out_path = OUT
    if len(sys.argv) >= 3 and sys.argv[1] == "--panels":
        sel_panels = sys.argv[2].split(",")
        tag = "_".join(p.split("_")[0] for p in sel_panels)
        out_path = OUT.with_name(f"parsimony_g2_{tag}.json")
    results = {"n_ens": n_ens, "arms": [a[0] for a in pfh.ARMS], "panels": {}}

    for pn in sel_panels:
        cfg = gold.PANELS[pn]
        tp = time.time()
        data, sb = gold.load_cached(pn)
        X, R, floors, K = data["X"], data["R"], data["floors"], int(data["K"])
        T, N = X.shape
        horizons = cfg["horizons"]
        max_h = max(horizons)
        min_train = 78 if T >= 180 else (36 if T >= 80 else 22)
        origins = np.unique(np.round(np.linspace(min_train, T - max_h - 1, 5)).astype(int)).tolist()

        med_K = np.array([np.nanmedian(X[t, np.isfinite(R[t]) & (R[t] <= K)]) for t in range(T)])
        Xr = X - med_K[:, None]
        A = np.where(np.isfinite(X), np.expm1(np.clip(X, 0.0, 40.0)), 0.0)
        tot_K = np.sum(np.where(np.isfinite(R) & (R <= K), A, 0.0), axis=1)
        S_share = A / np.maximum(tot_K[:, None], 1.0)

        arm_names = [a[0] for a in pfh.ARMS]
        per_origin = {an: [] for an in arm_names}

        for oi, T0 in enumerate(origins):
            X_tr, R_tr, fl_tr = X[:T0], R[:T0], floors[:T0]
            # Training permanent rank & volatility tercile (strictly prefix!)
            pen = np.where(np.isfinite(R_tr), R_tr, fl_tr[:, None])
            pr = np.mean(pen, axis=0)
            o_pr = np.argsort(pr, kind="stable")
            pr_ord = np.empty(N, dtype=int)
            pr_ord[o_pr] = np.arange(1, N + 1)

            # Common truth-defined cohort: entities in training top-K (by permanent rank) observed at T0-1
            pres_T0 = np.isfinite(X[T0 - 1])
            all_K = np.flatnonzero((pr_ord <= K) & pres_T0)
            head_idx = np.flatnonzero((pr_ord <= K // 16) & pres_T0)
            mid_idx = np.flatnonzero((pr_ord > K // 16) & (pr_ord <= K // 2) & pres_T0)
            outer_idx = np.flatnonzero((pr_ord > K // 2) & (pr_ord <= K) & pres_T0)
            hd_eval_idx = np.flatnonzero((pr_ord <= K // 4) & pres_T0)

            # Training volatility terciles within all_K
            Xc_tr = X_tr - cr._top_k_center(X_tr, R_tr, K)
            with np.errstate(all="ignore"):
                vol_tr = np.nanmedian(np.abs(np.diff(Xc_tr[:, all_K], axis=0)), axis=0)
            vol_tr = np.where(np.isfinite(vol_tr), vol_tr, np.nanmedian(vol_tr))
            q33, q67 = np.quantile(vol_tr, [1.0 / 3.0, 2.0 / 3.0])
            cohorts = {
                "all": all_K,
                "head_K16": head_idx,
                "mid_K16_K2": mid_idx,
                "outer_K2_K": outer_idx,
                "vol_low": all_K[vol_tr <= q33],
                "vol_mid": all_K[(vol_tr > q33) & (vol_tr <= q67)],
                "vol_high": all_K[vol_tr > q67],
            }

            Xr_true = {h: Xr[T0 - 1 + h] for h in horizons}
            R_true = {h: R[T0 - 1 + h] for h in horizons}
            S_true = {h: S_share[T0 - 1 + h] for h in horizons}
            S_T0 = S_share[T0 - 1]
            med_T0 = float(med_K[T0 - 1])

            arms_p = pfh.fit_all_arms(X_tr, R_tr, K, floors=fl_tr, spec_b=sb if cfg["spec_b"] else None)
            for an in arm_names:
                p = arms_p[an]
                filt = cr.filter_endpoints(X_tr, R_tr, p)
                fc = gold._forecast_exact_single_pass(filt, p, horizons, n_ens=n_ens, seed=9000 + 100 * oi)
                ev = _eval_origin_arm(fc, filt, p, Xr_true, R_true, S_true, S_T0, med_T0, K, horizons,
                                      cohorts, head_idx, hd_eval_idx, n_ens)
                per_origin[an].append(ev)

        # Aggregate & compute exact paired relative % deltas + 90% UB vs M0_R6!
        p_out = {"origins": origins, "horizons": horizons, "arms": {}}
        base_orig = per_origin["M0_R6"]

        print(f"\n=== GOAL 2 PARSIMONY ABLATION: {pn} (5 paired origins x M=39, vs M0_R6) ===")
        h_short = str(horizons[1])  # h=4
        h_long = str(horizons[-1])  # h=13/26/52
        print(f"  {'Arm':<18} {'sc':>2} | h={h_short} ALL dXC% (UB90) / HD cov90 / OUT cov90 | h={h_long} ALL dXC% / HD dXC% / HD cov90 / OUT cov90 | V-HI dXC%")
        print("  " + "-" * 124)

        for an, acfg in pfh.ARMS:
            a_sum = {"sc": acfg["sc"], "by_h": {}}
            for h in horizons:
                hs = str(h)
                hs_dict = {"strata": {}}
                for sname in ("all", "head_K16", "mid_K16_K2", "outer_K2_K", "vol_low", "vol_mid", "vol_high"):
                    s_dict = {}
                    for mkey in ("x_crps", "lr_crps", "cov90", "kal_mae", "width", "lo_miss", "hi_miss", "med_err"):
                        vals = np.array([per_origin[an][oi][hs]["strata"][sname][mkey] for oi in range(len(origins))])
                        bvals = np.array([base_orig[oi][hs]["strata"][sname][mkey] for oi in range(len(origins))])
                        s_dict[mkey] = float(np.nanmean(vals))
                        if mkey in ("x_crps", "lr_crps", "kal_mae"):
                            rel = 100.0 * (vals - bvals) / np.maximum(bvals, 1e-9)
                            se = float(np.nanstd(rel, ddof=1) / math.sqrt(len(origins)))
                            s_dict[f"{mkey}_rel_pct"] = float(np.nanmean(rel))
                            s_dict[f"{mkey}_rel_ub90"] = float(np.nanmean(rel) + t90 * se)
                        elif mkey == "cov90":
                            dc = vals - bvals
                            s_dict["cov90_diff"] = float(np.nanmean(dc))
                    hs_dict["strata"][sname] = s_dict
                hs_dict["fbrier_hd"] = float(np.mean([per_origin[an][oi][hs]["fbrier_hd"] for oi in range(len(origins))]))
                hs_dict["share_hd_mae_ppm"] = float(np.mean([per_origin[an][oi][hs]["share_hd_mae_ppm"] for oi in range(len(origins))]))
                hs_dict["share_hd_corr"] = float(np.mean([per_origin[an][oi][hs]["share_hd_corr"] for oi in range(len(origins))]))
                a_sum["by_h"][hs] = hs_dict
            p_out["arms"][an] = a_sum

            s4 = a_sum["by_h"][h_short]["strata"]
            sL = a_sum["by_h"][h_long]["strata"]
            print(f"  {an:<18} {acfg['sc']:>2} | {s4['all']['x_crps_rel_pct']:+6.2f}% ({s4['all']['x_crps_rel_ub90']:+5.2f}%) "
                  f"/ {s4['head_K16']['cov90']:.3f} / {s4['outer_K2_K']['cov90']:.3f}   | "
                  f"{sL['all']['x_crps_rel_pct']:+6.2f}% / {sL['head_K16']['x_crps_rel_pct']:+6.2f}% / "
                  f"{sL['head_K16']['cov90']:.3f} / {sL['outer_K2_K']['cov90']:.3f}   | {s4['vol_high']['x_crps_rel_pct']:+6.2f}%")

        results["panels"][pn] = p_out
        print(f"  [{pn} done in {time.time()-tp:.1f}s]", flush=True)

    results["elapsed_sec"] = round(time.time() - t0, 1)
    out_path.write_text(json.dumps(results, indent=2))
    print(f"\nSaved {out_path} ({time.time()-t0:.1f}s)")


if __name__ == "__main__":
    main()
