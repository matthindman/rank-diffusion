#!/usr/bin/env python3
"""Experiment 3 (EXPLICITLY LABELED POST HOC):
1. Clean audit of GHArchive's 4 damaged October 2021 weeks (2021-10-04..2021-10-25)
2. Platform-centered X_c evaluation of Stack Overflow (removes cumulative ViewCount snapshot drift)
3. Exact gamma_L in {0.0, 0.5, 0.75, 1.0} sweep across ALL 5 long/medium panels
   (FB, IG, SO Views, GH Stars, GH Activity) for calm-to-volatile coverage tilt & X-CRPS!
4. Complete Stack Overflow items (truncation-free N) h=1..52 summary check.
5. Check exact GitHub entry/breakout share explaining bnd > 1.
"""
from __future__ import annotations

import copy
import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path.insert(0, str(ROOT / "llm_fitting"))
sys.path.insert(0, str(HERE))

import common_rankdiff as crd  # noqa: E402
import exp2_cross_platform_eval as e2  # noqa: E402
import sv_theory as svt  # noqa: E402

GH_BAD_WEEKS = pd.to_datetime(["2021-10-04", "2021-10-11", "2021-10-18", "2021-10-25"])


def run_centered_tilt_audit(name: str, drop_gh_bad: bool = False) -> dict:
    t0 = time.time()
    df, K, cc, is_ext = e2.load_panel_df(name)
    if drop_gh_bad:
        df = df[~df["date"].isin(GH_BAD_WEEKS)].reset_index(drop=True)
    full = e2.build_matrix(df, K=K, buffer_mult=4, count_col=cc)
    X, R, pr_ord, T = full["X"], full["R"], full["pr_ord"], full["T"]
    pmean = crd._top_k_center(X, R, K)
    Xc = X - pmean

    # Clean non-parametric check on cleaned data
    tail = svt.compute_tail_and_within_diagnostics(Xc, pr_ord, K)
    acf = svt.compute_volatility_acf_and_fit_sv(Xc, pr_ord, K, step_h=1, min_fit_lag=2)
    bnd = e2.compute_boundary_crossing_ratio(X, R, K, block=13 if T >= 60 else 7)
    exits = e2.compute_overtaking_exits(R, K)

    # Check github_stars & activity: fraction of top-K entrants that were NEVER observed in prior 13 weeks
    new_entrant_frac = np.nan
    if T >= 40:
        n_ent, n_new = 0, 0
        for t in range(13, T):
            in_t = np.isfinite(R[t]) & (R[t] <= K)
            in_prev = np.isfinite(R[t - 1]) & (R[t - 1] <= K)
            ent = np.flatnonzero(in_t & ~in_prev)
            if ent.size:
                n_ent += int(ent.size)
                seen13 = np.any(np.isfinite(R[t - 13:t, ent]), axis=0)
                n_new += int((~seen13).sum())
        new_entrant_frac = n_new / max(n_ent, 1)

    # Rolling-origin gamma_L sweep on M_P4 & M_SV_clock (centered Y so SO snapshot drift cancels!)
    if T >= 180:
        horizons = [1, 4, 13, 26, 52]
        origins = [int(T * f) for f in (0.45, 0.52, 0.59, 0.66, 0.73)]
    elif T >= 75:
        horizons = [1, 4, 13, 26]
        origins = [int(T * f) for f in (0.42, 0.49, 0.56, 0.63, 0.69)]
    else:
        horizons = [1, 4, 13]
        origins = [int(T * f) for f in (0.46, 0.53, 0.60, 0.67, 0.73)]

    specs = [
        ("P4_gL0.0", "p4", 0.0),
        ("P4_gL0.5", "p4", 0.5),
        ("P4_gL1.0", "p4", 1.0),
        ("SV_gL0.5", "sv", 0.5),
        ("SV_gL0.75", "sv", 0.75),
        ("SV_gL1.0", "sv", 1.0),
    ]
    agg = {s[0]: {str(h): {"crps": [], "cov90": [], "tilt": []} for h in horizons} for s in specs}

    dates_all = np.sort(df["date"].unique())
    for oi, T0 in enumerate(origins):
        tr = e2.build_matrix(df, K=K, buffer_mult=4, t_max_idx=T0)
        X_tr, R_tr, floors_tr, keep_ids, N, pr_t = tr["X"], tr["R"], tr["floors"], tr["keep_ids"], tr["N"], tr["pr_ord"]
        pmean_tr = crd._top_k_center(X_tr, R_tr, K)
        Xc_tr = X_tr - pmean_tr
        last_pm = float(pmean_tr[-1, 0])

        id_to_j = {eid: j for j, eid in enumerate(keep_ids)}
        hor_obs = {}
        for h in horizons:
            tt = T0 - 1 + h
            if tt >= len(dates_all):
                continue
            sub_h = df[(df["date"] == dates_all[tt]) & (df["metric_value"] > 0)]
            if len(sub_h) == 0:
                continue
            # Top-K median of target week (exact centering removes global snapshot drift / outage shift!)
            sub_vals = sub_h["metric_value"].to_numpy(dtype=float)
            topK_med = float(np.median(np.log1p(np.sort(sub_vals)[::-1][:min(K, sub_vals.size)])))
            y_Xc = np.full(N, np.nan)
            sub_m = sub_h[sub_h["entity_id"].isin(id_to_j)]
            jj = sub_m["entity_id"].map(id_to_j).to_numpy(dtype=int)
            y_Xc[jj] = np.log1p(sub_m["metric_value"].to_numpy(dtype=float)) - topK_med
            hor_obs[h] = y_Xc

        # Training volatility terciles inside 4 rank bands
        dX_tr = np.diff(Xc_tr, axis=0)
        with np.errstate(all="ignore"):
            emp_vol = np.nanmedian(np.abs(dX_tr), axis=0)
        topK_mask = (pr_t <= K) & np.isfinite(emp_vol) & (np.isfinite(X_tr).sum(axis=0) >= 8)
        vol_group = np.full(N, -1, dtype=int)
        rb_edges = np.geomspace(1, K + 1, 5)
        for bi in range(4):
            bm = topK_mask & (pr_t >= rb_edges[bi]) & (pr_t < rb_edges[bi + 1] + (1 if bi == 3 else 0))
            if bm.sum() >= 30:
                q33, q67 = np.quantile(emp_vol[bm], [1.0 / 3.0, 2.0 / 3.0])
                vol_group[bm & (emp_vol <= q33)] = 0
                vol_group[bm & (emp_vol > q33) & (emp_vol < q67)] = 1
                vol_group[bm & (emp_vol >= q67)] = 2

        p_jump_base = crd.estimate_common(X_tr, R_tr, K=K, floors=floors_tr, scale_moment="meta",
                                          asymmetry=False, innov_mode="gaussian", refine_drift=False)
        p_smooth = crd.estimate_common(X_tr, R_tr, K=K, floors=floors_tr, scale_moment="variance",
                                       asymmetry=False, innov_mode="gaussian", refine_drift=False)
        svf = svt.compute_volatility_acf_and_fit_sv(Xc_tr, pr_t, K=K, step_h=1, min_fit_lag=2)["sv_fit"]
        hs_eval = sorted(hor_obs.keys())
        M_ENS = 39
        fc = {}
        for sname, kind, gL in specs:
            if kind == "p4":
                pm = copy.deepcopy(p_jump_base)
                pm.gamma_L = gL
                filt = crd.filter_endpoints(X_tr, R_tr, pm, floors_tr=floors_tr)
                fc[sname] = crd.forecast_endpoints(filt, pm, hs_eval, n_ens=M_ENS, seed=2000 + 100 * oi)
            else:
                fc[sname] = svt.sv_filter_and_forecast(
                    X_tr, R_tr, p_smooth,
                    s_stat=float(svf["s_stat"]), s_dyn=float(svf["s_dyn"]), rho_h=float(svf["rho_h"]),
                    horizons=hs_eval, n_ens=M_ENS, seed=2000 + 100 * oi, gamma_L=gL,
                )

        for h in hs_eval:
            y_Xc = hor_obs[h]
            cohort = topK_mask & np.isfinite(y_Xc)
            for sname, _, _ in specs:
                cohort &= np.all(np.isfinite(fc[sname][h][0]), axis=1)
            if cohort.sum() < 100:
                continue
            yc = y_Xc[cohort]
            vgc = vol_group[cohort]
            for sname, _, _ in specs:
                # Center ensemble by its own top-K median (removes level drift cleanly!)
                eX = fc[sname][h][0]
                eX_med = np.nanmedian(eX[pr_t <= K], axis=0, keepdims=True)
                ec = (eX - eX_med)[cohort]
                cr = e2.crps_ensemble(ec, yc)
                es = np.sort(ec, axis=1)
                cov = (yc >= es[:, 1]) & (yc <= es[:, 37])
                agg[sname][str(h)]["crps"].append(float(np.nanmean(cr)))
                agg[sname][str(h)]["cov90"].append(float(np.mean(cov)))
                if (vgc == 0).sum() >= 30 and (vgc == 2).sum() >= 30:
                    agg[sname][str(h)]["tilt"].append(100.0 * float(np.mean(cov[vgc == 0]) - np.mean(cov[vgc == 2])))

    # Summarize
    summary = {}
    for sname, _, _ in specs:
        summary[sname] = {}
        for h in horizons:
            d = agg[sname][str(h)]
            if d["crps"]:
                summary[sname][str(h)] = dict(
                    crps=round(float(np.mean(d["crps"])), 5),
                    cov90=round(float(np.mean(d["cov90"])), 4),
                    tilt_pp=round(float(np.mean(d["tilt"])), 2),
                )
    print(f"\n=== POST-HOC AUDIT: {name} (drop_gh_bad={drop_gh_bad}) [{time.time()-t0:.1f}s] ===")
    print(f"  bnd={bnd['pooled_ratio']} {bnd['by_rank']} | new_entrant_13w={new_entrant_frac:.3f}")
    print(f"  SV={acf['sv_fit']['s_stat']}/{acf['sv_fit']['s_dyn']}/rho={acf['sv_fit']['rho_h']} (R2={acf['sv_fit']['fit_r2']})")
    print(f"  Tail raw: {dict(zip(tail['horizons'], tail['var_iqr_raw']))}")
    for h in horizons:
        hs = str(h)
        row = " | ".join(f"{sn}:{summary[sn][hs]['crps']:.4f}(c={summary[sn][hs]['cov90']:.3f},t={summary[sn][hs]['tilt_pp']:+.2f})"
                         for sn, _, _ in specs if hs in summary[sn])
        print(f"  h={h:2d}: {row}", flush=True)
    return dict(name=name, drop_gh_bad=drop_gh_bad, boundary=bnd, new_entrant_13w=round(new_entrant_frac, 4),
                tail=tail, sv_fit=acf["sv_fit"], exits=exits, scores=summary)


def main():
    out = {}
    out["github_stars_clean"] = run_centered_tilt_audit("github_stars", drop_gh_bad=True)
    out["github_activity_clean"] = run_centered_tilt_audit("github_activity", drop_gh_bad=True)
    out["stackoverflow_views_centered"] = run_centered_tilt_audit("stackoverflow_views", drop_gh_bad=False)
    out["stackoverflow_items_centered"] = run_centered_tilt_audit("stackoverflow_items", drop_gh_bad=False)
    out["facebook_cutdown_centered"] = run_centered_tilt_audit("facebook_cutdown", drop_gh_bad=False)
    out["instagram_hm_centered"] = run_centered_tilt_audit("instagram_hm", drop_gh_bad=False)
    out_p = HERE / "outputs" / "exp3_posthoc_audit.json"
    out_p.write_text(json.dumps(out, indent=2))
    print(f"\nSaved {out_p}", flush=True)


if __name__ == "__main__":
    main()
