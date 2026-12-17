#!/usr/bin/env python3
"""Surgical Goal 2 rerun for R3_firm_gabaix after Opus 5.5 caught double-added last_pmean at line 864.

Re-runs only P4_m3_9sc (verifying bit-identical match with saved JSON) and R3_firm_gabaix
on all 3 panels with identical origins, cohorts, and RNG seeds, patches R3_firm_gabaix
into the saved Goal 2 JSONs, and reports R3's reflecting-floor hit diagnostics.
"""
import json
import math
import time
from pathlib import Path
import numpy as np
from scipy.stats import t as t_dist

import rival_models_suite as rms

BASE = Path(__file__).resolve().parent
PANELS = ["facebook_a", "reddit_comments_ext", "reddit_submissions_long"]


def main():
    t0 = time.time()
    n_ens = 39
    t90 = float(t_dist.ppf(0.90, df=4))

    g2_main = json.load(open(BASE / "rival_g2_results.json"))
    g2_fbrs = json.load(open(BASE / "rival_g2_facebook_reddit.json"))
    g2_rc = json.load(open(BASE / "rival_g2_reddit.json"))

    for pn in PANELS:
        tp = time.time()
        cfg = rms.gold.PANELS[pn]
        data, sb = rms.gold.load_cached(pn)
        X, R, fl, K = data["X"], data["R"], data["floors"], int(data["K"])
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

        per_origin = {"P4_m3_9sc": [], "R3_firm_gabaix": []}
        floor_hits = []

        for oi, T0 in enumerate(origins):
            X_tr, R_tr, fl_tr = X[:T0], R[:T0], fl[:T0]
            pen = np.where(np.isfinite(R_tr), R_tr, fl_tr[:, None])
            pr = np.mean(pen, axis=0)
            pr_ord = np.empty(N, dtype=int)
            pr_ord[np.argsort(pr, kind="stable")] = np.arange(1, N + 1)

            pres_T0 = np.isfinite(X[T0 - 1])
            all_K = np.flatnonzero((pr_ord <= K) & pres_T0)
            head_idx = np.flatnonzero((pr_ord <= K // 16) & pres_T0)
            mid_idx = np.flatnonzero((pr_ord > K // 16) & (pr_ord <= K // 2) & pres_T0)
            outer_idx = np.flatnonzero((pr_ord > K // 2) & (pr_ord <= K) & pres_T0)
            hd_eval_idx = np.flatnonzero((pr_ord <= K // 4) & pres_T0)

            med_tr = rms.cr._top_k_center(X_tr, R_tr, K)[:, 0]
            Xc_tr = X_tr - med_tr[:, None]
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

            fits = rms.fit_all_rivals(X_tr, R_tr, K, fl_tr, spec_b=sb if cfg["spec_b"] else None)
            sd_o = 9000 + 100 * oi

            # P4 (bit-identity check)
            af_p4 = fits["P4_m3_9sc"]
            filt_p4 = rms.cr.filter_endpoints(X_tr, R_tr, af_p4)
            fc_p4 = rms.gold._forecast_exact_single_pass(filt_p4, af_p4, horizons, n_ens=n_ens, seed=sd_o)
            per_origin["P4_m3_9sc"].append(
                rms.eval_origin_universal(fc_p4, Xr_true, R_true, S_true, S_T0, K, horizons, cohorts, head_idx, hd_eval_idx, n_ens)
            )

            # Fixed R3
            af_r3 = fits["R3_firm_gabaix"]
            fc_r3 = rms.forecast_r3_firm_gabaix(af_r3, X_tr, R_tr, horizons, n_ens, sd_o)
            per_origin["R3_firm_gabaix"].append(
                rms.eval_origin_universal(fc_r3, Xr_true, R_true, S_true, S_T0, K, horizons, cohorts, head_idx, hd_eval_idx, n_ens)
            )

            # Quick diagnostic: fraction of all_K entities initialized near/below floor
            filt_r3 = rms.cr.filter_endpoints(X_tr, R_tr, af_r3["params"])
            floor_hits.append(float(np.mean(filt_r3["L_hat"][all_K] <= af_r3["floor"] + 0.5)))

        # Verify P4 bit-identity against existing JSON
        saved_p4 = g2_main["panels"][pn]["arms"]["P4_m3_9sc"]["by_h"]
        base_orig = per_origin["P4_m3_9sc"]
        for h in horizons:
            hs = str(h)
            v_new = float(np.nanmean([base_orig[oi][hs]["strata"]["all"]["x_crps"] for oi in range(len(origins))]))
            v_old = saved_p4[hs]["strata"]["all"]["x_crps"]
            assert abs(v_new - v_old) < 1e-10, f"P4 mismatch on {pn} h={h}: {v_new} vs {v_old}"

        # Summarize fixed R3
        a_sum = {"sc": 6, "by_h": {}}
        for h in horizons:
            hs = str(h)
            hs_d = {"strata": {}}
            for sname in ("all", "head_K16", "mid_K16_K2", "outer_K2_K", "vol_low", "vol_mid", "vol_high"):
                sd_d = {}
                for mkey in ("x_crps", "lr_crps", "cov90", "med_mae", "width"):
                    vals = np.array([per_origin["R3_firm_gabaix"][oi][hs]["strata"][sname][mkey] for oi in range(len(origins))])
                    bvals = np.array([base_orig[oi][hs]["strata"][sname][mkey] for oi in range(len(origins))])
                    sd_d[mkey] = float(np.nanmean(vals))
                    if mkey in ("x_crps", "lr_crps", "med_mae"):
                        rel = 100.0 * (vals - bvals) / np.maximum(bvals, 1e-9)
                        se = float(np.nanstd(rel, ddof=1) / math.sqrt(len(origins)))
                        sd_d[f"{mkey}_rel_pct"] = float(np.nanmean(rel))
                        sd_d[f"{mkey}_rel_ub90"] = float(np.nanmean(rel) + t90 * se)
                    elif mkey == "cov90":
                        sd_d["cov90_diff"] = float(np.nanmean(vals - bvals))
                hs_d["strata"][sname] = sd_d
            hs_d["fbrier_hd"] = float(np.mean([per_origin["R3_firm_gabaix"][oi][hs]["fbrier_hd"] for oi in range(len(origins))]))
            hs_d["share_hd_mae_ppm"] = float(np.mean([per_origin["R3_firm_gabaix"][oi][hs]["share_hd_mae_ppm"] for oi in range(len(origins))]))
            hs_d["share_hd_corr"] = float(np.mean([per_origin["R3_firm_gabaix"][oi][hs]["share_hd_corr"] for oi in range(len(origins))]))
            a_sum["by_h"][hs] = hs_d

        g2_main["panels"][pn]["arms"]["R3_firm_gabaix"] = a_sum
        if pn in g2_fbrs["panels"]:
            g2_fbrs["panels"][pn]["arms"]["R3_firm_gabaix"] = a_sum
        if pn in g2_rc["panels"]:
            g2_rc["panels"][pn]["arms"]["R3_firm_gabaix"] = a_sum

        hl = str(horizons[-1])
        s1 = a_sum["by_h"]["1"]["strata"]
        s4 = a_sum["by_h"]["4"]["strata"]
        sL = a_sum["by_h"][hl]["strata"]
        print(
            f"[FIXED R3] {pn:<24} ({time.time()-tp:.1f}s) | P4 bit-exact OK | near-floor={np.mean(floor_hits):.3f} | "
            f"h1: X={s1['all']['x_crps_rel_pct']:+5.1f}% VLO={s1['vol_low']['x_crps_rel_pct']:+5.1f}% c90={s1['all']['cov90']:.3f} | "
            f"h4: X={s4['all']['x_crps_rel_pct']:+5.1f}% c90={s4['all']['cov90']:.3f} | "
            f"h{hl}: X={sL['all']['x_crps_rel_pct']:+5.1f}% HD={sL['head_K16']['x_crps_rel_pct']:+5.1f}% OUT={sL['outer_K2_K']['x_crps_rel_pct']:+5.1f}% "
            f"R={sL['all']['lr_crps_rel_pct']:+5.1f}% c90={sL['all']['cov90']:.3f} fBr={a_sum['by_h'][hl]['fbrier_hd']:.4f}",
            flush=True,
        )

    (BASE / "rival_g2_results.json").write_text(json.dumps(g2_main, indent=2))
    (BASE / "rival_g2_facebook_reddit.json").write_text(json.dumps(g2_fbrs, indent=2))
    (BASE / "rival_g2_reddit.json").write_text(json.dumps(g2_rc, indent=2))
    print(f"Patched all Goal 2 JSONs cleanly in {time.time()-t0:.1f}s", flush=True)


if __name__ == "__main__":
    main()
