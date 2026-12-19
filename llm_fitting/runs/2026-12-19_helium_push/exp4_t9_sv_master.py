#!/usr/bin/env python3
"""Experiment 4 (T9 Master Test): Attention-Clock SV vs. Discrete-Jump P4
on facebook_a (86w), reddit_comments_ext (213w), and reddit_submissions_long (212w).

Tests:
  1. Full SV Attention-Clock diagnostics (both min_fit_lag=2 AND min_fit_lag=4!)
  2. Direct N (item volume) vs. E (per-item reach) Attention-Clock Decomposition
  3. 6-model strictly prefix-trained Goal 2 benchmark (5 origins x M=39), stratified by
     permanent rank (HEAD <= K/16, MID, OUTER) and training volatility tercile (vol_low/mid/high):
       - M_smooth        (c_J=0, gamma_L=0)
       - M_P4_jump       (discrete c_J, gamma_L=0)
       - M_P4_gL05       (discrete c_J, gamma_L=0.5)
       - M_P4_gL1        (discrete c_J, gamma_L=1.0)
       - M_SV_clock_gL05 (0 jumps, dynamic Attention Clock, gamma_L=0.5)
       - M_SV_clock_gL1  (0 jumps, dynamic Attention Clock, gamma_L=1.0)
  4. Exact forecast vs. empirical Var/IQR^2(h) at h = 13, 26, 52!
  5. Exact calm-to-volatile coverage tilt across ALL strata & horizons!
  6. Directly tests whether M_SV_clock saves Reddit Comments h=52 HEAD (where smooth c_J=0 failed +6.81%!).

Runs 100% sandboxed on compact T9 lean caches in data/. Zero sealed contact.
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

T9_SPECS = [
    ("facebook_a", 3500, "item_count"),
    ("reddit_comments_ext", 12500, "item_count"),
    ("reddit_submissions_long", 5000, "item_count"),
]


def load_t9_lean(name: str) -> pd.DataFrame:
    p = HERE / "data" / f"t9_{name}_lean.parquet"
    df = pd.read_parquet(p)
    df["date"] = pd.to_datetime(df["date"])
    df["entity_id"] = df["entity_id"].astype(str)
    return df


def decompose_ne_attention_clock(X: np.ndarray, C_item: np.ndarray | None, pr_ord: np.ndarray, K: int) -> dict:
    """Measure the dynamic Attention Clock separately on total X, log item count N, and log per-item E."""
    if C_item is None:
        return {}
    out = {}
    lN = np.log1p(np.maximum(C_item, 0.0))
    lN = np.where(np.isfinite(X) & np.isfinite(C_item) & (C_item > 0), lN, np.nan)
    lE = np.where(np.isfinite(lN), X - lN, np.nan)
    for tag, mat in [("total_X", X), ("items_N", lN), ("reach_E", lE)]:
        pmean = np.nanmedian(np.where(pr_ord[None, :] <= K, mat, np.nan), axis=1, keepdims=True)
        mc = mat - pmean
        tail = svt.compute_tail_and_within_diagnostics(mc, pr_ord, K, horizons=[1, 4, 13, 26, 52])
        acf2 = svt.compute_volatility_acf_and_fit_sv(mc, pr_ord, K, step_h=1, min_fit_lag=2)
        acf4 = svt.compute_volatility_acf_and_fit_sv(mc, pr_ord, K, step_h=1, min_fit_lag=4)
        out[tag] = dict(
            sv_lag2=acf2["sv_fit"],
            sv_lag4=acf4["sv_fit"],
            c_abs_lag1=acf2["c_abs"][0] if acf2["c_abs"] else None,
            c_abs_lag4=acf2["c_abs"][3] if len(acf2["c_abs"]) > 3 else None,
            split_half_ratio=acf2["split_half_ratio"],
            split_half_corr=acf2["split_half_corr"],
            tail_raw=dict(zip(tail["horizons"], tail["var_iqr_raw"])),
            tail_oob=dict(zip(tail["horizons"], tail["var_iqr_within_oob"])),
        )
    return out


def eval_t9_panel(name: str, K: int, count_col: str) -> dict:
    t0 = time.time()
    print(f"\n==================== T9: {name} (K={K}) ====================", flush=True)
    df = load_t9_lean(name)
    full = e2.build_matrix(df, K=K, buffer_mult=4, count_col=count_col)
    X, R, C_item, pr_ord, T = full["X"], full["R"], full["C_item"], full["pr_ord"], full["T"]
    pmean = crd._top_k_center(X, R, K)
    Xc = X - pmean

    # 1. Full SV diagnostics + N vs E Attention-Clock Decomposition!
    ne_clock = decompose_ne_attention_clock(X, C_item, pr_ord, K)
    pa = e2.compute_portfolio_and_asymmetry(X, C_item, pr_ord, K)
    exits = e2.compute_overtaking_exits(R, K)
    bnd = e2.compute_boundary_crossing_ratio(X, R, K, block=13 if T >= 60 else 7)
    print(f"  T={T}w ({full['full_df_min_date']}..{full['full_df_max_date']}), med@K={full['raw_med_at_K']:.1f}, bnd={bnd['pooled_ratio']}, imm+ret={exits['imm_plus_ret_share']:.3f}")
    for tag, d in ne_clock.items():
        s2, s4 = d["sv_lag2"], d["sv_lag4"]
        print(f"  Clock [{tag:7s}]: lag2=({s2['s_stat']:.3f}/{s2['s_dyn']:.3f}/rho={s2['rho_h']:.3f}, hl={s2['half_life_w']}w, dyn={s2['dyn_share']:.2f}, R2={s2['fit_r2']:.3f}) "
              f"| lag4=({s4['s_stat']:.3f}/{s4['s_dyn']:.3f}/rho={s4['rho_h']:.3f}, R2={s4['fit_r2']:.3f}) | sh={d['split_half_ratio']}x")
        print(f"                   tail_raw={d['tail_raw']} | tail_oob={d['tail_oob']}", flush=True)

    # 2. Stratified 6-model rolling-origin Goal 2 benchmark (5 strictly prefix-trained origins x M=39)
    if T >= 180:
        horizons = [1, 4, 13, 26, 52]
        origins = [int(T * f) for f in (0.45, 0.52, 0.59, 0.66, 0.73)]
    else:
        horizons = [1, 4, 13, 26]
        origins = [int(T * f) for f in (0.42, 0.49, 0.56, 0.63, 0.69)]

    models = ["M_smooth", "M_P4_jump", "M_P4_gL05", "M_P4_gL1", "M_SV_gL05", "M_SV_gL1", "rank_bin"]
    strata_keys = ["all", "head", "mid", "outer", "vol_low", "vol_mid", "vol_high"]
    agg = {m: {str(h): {sk: {"crps": [], "cov90": [], "lR": []} for sk in strata_keys}
               for h in horizons} for m in models}
    tail_check = {m: {str(h): [] for h in horizons if h >= 13} for m in models[:6]}
    origin_params = []

    dates_all = np.sort(df["date"].unique())
    for oi, T0 in enumerate(origins):
        tr = e2.build_matrix(df, K=K, buffer_mult=4, t_max_idx=T0)
        X_tr, R_tr, floors_tr, keep_ids, N, pr_t = tr["X"], tr["R"], tr["floors"], tr["keep_ids"], tr["N"], tr["pr_ord"]
        pmean_tr = crd._top_k_center(X_tr, R_tr, K)
        Xc_tr = X_tr - pmean_tr

        id_to_j = {eid: j for j, eid in enumerate(keep_ids)}
        hor_obs = {}
        for h in horizons:
            tt = T0 - 1 + h
            if tt >= len(dates_all):
                continue
            sub_h = df[(df["date"] == dates_all[tt]) & (df["metric_value"] > 0)].copy()
            if len(sub_h) == 0:
                continue
            sub_h["rk"] = sub_h["metric_value"].rank(method="first", ascending=False)
            y_X = np.full(N, np.nan)
            y_R = np.full(N, np.nan)
            sub_m = sub_h[sub_h["entity_id"].isin(id_to_j)]
            jj = sub_m["entity_id"].map(id_to_j).to_numpy(dtype=int)
            y_X[jj] = np.log1p(sub_m["metric_value"].to_numpy(dtype=float))
            y_R[jj] = sub_m["rk"].to_numpy(dtype=float)
            hor_obs[h] = (y_X, y_R)

        # Permanent rank strata & within-rank volatility terciles (zero current-rank bias!)
        dX_tr = np.diff(Xc_tr, axis=0)
        with np.errstate(all="ignore"):
            emp_vol = np.nanmedian(np.abs(dX_tr), axis=0)
        topK = (pr_t <= K) & np.isfinite(emp_vol) & (np.isfinite(X_tr).sum(axis=0) >= 8)
        m_head = pr_t <= max(10, K // 16)
        m_mid = (pr_t > max(10, K // 16)) & (pr_t <= K // 2)
        m_out = (pr_t > K // 2) & (pr_t <= K)
        vg = np.full(N, -1, dtype=int)
        rb_edges = np.geomspace(1, K + 1, 5)
        for bi in range(4):
            bm = topK & (pr_t >= rb_edges[bi]) & (pr_t < rb_edges[bi + 1] + (1 if bi == 3 else 0))
            if bm.sum() >= 30:
                q33, q67 = np.quantile(emp_vol[bm], [1.0 / 3.0, 2.0 / 3.0])
                vg[bm & (emp_vol <= q33)] = 0
                vg[bm & (emp_vol > q33) & (emp_vol < q67)] = 1
                vg[bm & (emp_vol >= q67)] = 2

        # Fit strictly on prefix X_tr, R_tr
        p_smooth = crd.estimate_common(X_tr, R_tr, K=K, floors=floors_tr, scale_moment="variance",
                                       asymmetry=False, innov_mode="gaussian", refine_drift=False)
        p_p4 = crd.estimate_common(X_tr, R_tr, K=K, floors=floors_tr, scale_moment="meta",
                                   asymmetry=False, innov_mode="gaussian", refine_drift=False)
        p_p4_05 = copy.deepcopy(p_p4); p_p4_05.gamma_L = 0.5
        p_p4_10 = copy.deepcopy(p_p4); p_p4_10.gamma_L = 1.0

        # SV parameters strictly on prefix Xc_tr (use clean min_fit_lag=4? Report both; use lag=2 matching exp2 pre-spec!)
        svf2 = svt.compute_volatility_acf_and_fit_sv(Xc_tr, pr_t, K=K, step_h=1, min_fit_lag=2)["sv_fit"]
        origin_params.append(dict(
            T0=T0, s_stat=svf2["s_stat"], s_dyn=svf2["s_dyn"], rho_h=svf2["rho_h"],
            hl=svf2["half_life_w"], p4_cJ=round(float(p_p4.jump_c), 5), p4_s_vol=round(float(p_p4.s_vol), 4),
        ))

        M_ENS = 39
        hs_eval = sorted(hor_obs.keys())
        fc = {}
        for mname, pm in [("M_smooth", p_smooth), ("M_P4_jump", p_p4), ("M_P4_gL05", p_p4_05), ("M_P4_gL1", p_p4_10)]:
            filt = crd.filter_endpoints(X_tr, R_tr, pm, floors_tr=floors_tr)
            fc[mname] = crd.forecast_endpoints(filt, pm, hs_eval, n_ens=M_ENS, seed=3000 + 100 * oi)

        fc["M_SV_gL05"] = svt.sv_filter_and_forecast(
            X_tr, R_tr, p_smooth, s_stat=float(svf2["s_stat"]), s_dyn=float(svf2["s_dyn"]),
            rho_h=float(svf2["rho_h"]), horizons=hs_eval, n_ens=M_ENS, seed=3000 + 100 * oi, gamma_L=0.5,
        )
        fc["M_SV_gL1"] = svt.sv_filter_and_forecast(
            X_tr, R_tr, p_smooth, s_stat=float(svf2["s_stat"]), s_dyn=float(svf2["s_dyn"]),
            rho_h=float(svf2["rho_h"]), horizons=hs_eval, n_ens=M_ENS, seed=3000 + 100 * oi, gamma_L=1.0,
        )

        # Rank-bin climatology baseline
        fc["rank_bin"] = {}
        rng_rb = np.random.default_rng(7000 + oi)
        last_X = np.where(np.isfinite(X_tr[-1]), X_tr[-1], np.nanmean(X_tr[-4:], axis=0))
        edges_rb = np.geomspace(1, N + 1, 9)
        rb_idx = np.clip(np.searchsorted(edges_rb, pr_t, side="right") - 1, 0, 7)
        for h in hs_eval:
            ens_X = np.full((N, M_ENS), np.nan)
            ens_R = np.full((N, M_ENS), np.nan)
            if h < T0 - 2:
                dx_h = X_tr[h:] - X_tr[:-h]
                for b in range(8):
                    mb = rb_idx == b
                    pool = dx_h[:, mb][np.isfinite(dx_h[:, mb])]
                    if pool.size >= 50:
                        ens_X[mb] = last_X[mb, None] + pool[rng_rb.integers(0, pool.size, size=(int(mb.sum()), M_ENS))]
                for mm in range(M_ENS):
                    okm = np.flatnonzero(np.isfinite(ens_X[:, mm]))
                    if okm.size:
                        oo = okm[np.argsort(-ens_X[okm, mm], kind="stable")]
                        ens_R[oo, mm] = np.arange(1, oo.size + 1, dtype=float)
            fc["rank_bin"][h] = (ens_X, ens_R)

        for h in hs_eval:
            y_X, y_R = hor_obs[h]
            cohort = topK & np.isfinite(y_X)
            for m in models:
                cohort &= np.all(np.isfinite(fc[m][h][0]), axis=1)
            if cohort.sum() < 100:
                continue
            yXc = y_X[cohort]
            yRc = np.log(np.maximum(y_R[cohort], 1.0))
            s_masks = {
                "all": np.ones(int(cohort.sum()), dtype=bool),
                "head": m_head[cohort],
                "mid": m_mid[cohort],
                "outer": m_out[cohort],
                "vol_low": vg[cohort] == 0,
                "vol_mid": vg[cohort] == 1,
                "vol_high": vg[cohort] == 2,
            }
            for m in models:
                eXc = fc[m][h][0][cohort]
                eRc = np.log(np.maximum(np.where(np.isfinite(fc[m][h][1][cohort]), fc[m][h][1][cohort], N + 1.0), 1.0))
                cr = e2.crps_ensemble(eXc, yXc)
                crr = e2.crps_ensemble(eRc, yRc)
                es = np.sort(eXc, axis=1)
                cov = (yXc >= es[:, 1]) & (yXc <= es[:, 37])
                for sk, sm in s_masks.items():
                    if sm.sum() >= 20:
                        agg[m][str(h)][sk]["crps"].append(float(np.nanmean(cr[sm])))
                        agg[m][str(h)][sk]["lR"].append(float(np.nanmean(crr[sm])))
                        agg[m][str(h)][sk]["cov90"].append(float(np.mean(cov[sm])))
                if h >= 13 and m in tail_check:
                    dx_f = eXc - np.nanmedian(eXc, axis=1, keepdims=True)
                    dx_emp = yXc - np.nanmedian(eXc, axis=1)
                    tail_check[m][str(h)].append(dict(
                        sim=round(svt.tail_ratio_var_iqr(dx_f.ravel()), 4),
                        emp=round(svt.tail_ratio_var_iqr(dx_emp), 4),
                    ))
        print(f"  origin {oi+1}/{len(origins)} (T0={T0}) done [{time.time()-t0:.1f}s]", flush=True)

    # Summarize
    scores = {}
    for m in models:
        scores[m] = {}
        for h in horizons:
            hs = str(h)
            if not agg[m][hs]["all"]["crps"]:
                continue
            scores[m][hs] = {}
            for sk in strata_keys:
                d = agg[m][hs][sk]
                if d["crps"]:
                    scores[m][hs][sk] = dict(
                        crps=round(float(np.mean(d["crps"])), 5),
                        lR=round(float(np.mean(d["lR"])), 5),
                        cov90=round(float(np.mean(d["cov90"])), 4),
                    )
            if "vol_low" in scores[m][hs] and "vol_high" in scores[m][hs]:
                scores[m][hs]["tilt_pp"] = round(
                    100.0 * (scores[m][hs]["vol_low"]["cov90"] - scores[m][hs]["vol_high"]["cov90"]), 2
                )

    print(f"\n  SUMMARY {name} (ALL & HEAD & TILT=low-high pp):")
    for h in horizons:
        hs = str(h)
        if hs not in scores["M_P4_jump"]:
            continue
        line = " | ".join(
            f"{m}: {scores[m][hs]['all']['crps']:.4f}(c={scores[m][hs]['all']['cov90']:.3f},hd={scores[m][hs]['head']['crps']:.4f}/{scores[m][hs]['head']['cov90']:.3f},t={scores[m][hs].get('tilt_pp'):+.2f})"
            for m in models[:6]
        )
        print(f"    h={h:2d}: {line}")
        if h >= 13 and tail_check["M_P4_jump"][hs]:
            sims = {m: round(float(np.mean([x["sim"] for x in tail_check[m][hs]])), 2) for m in models[:6]}
            emp = round(float(np.mean([x["emp"] for x in tail_check["M_P4_jump"][hs]])), 2)
            print(f"          Var/IQR^2 emp={emp}: {sims}", flush=True)

    res = dict(
        name=name, K=K, T=T, date_range=[full["full_df_min_date"], full["full_df_max_date"]],
        boundary=bnd, exits=exits, portfolio_asym=pa, ne_clock=ne_clock,
        horizons=horizons, origins=origins, origin_params=origin_params,
        scores=scores, tail_check=tail_check, elapsed_s=round(time.time() - t0, 1),
    )
    out_p = HERE / "outputs" / f"exp4_t9_{name}.json"
    out_p.write_text(json.dumps(res, indent=2))
    print(f"  Saved {out_p} ({res['elapsed_s']}s)", flush=True)
    return res


def main():
    which = sys.argv[1:] or [s[0] for s in T9_SPECS]
    for nm, K, cc in T9_SPECS:
        if nm in which:
            eval_t9_panel(nm, K, cc)


if __name__ == "__main__":
    main()
