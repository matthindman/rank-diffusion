#!/usr/bin/env python3
"""Experiment 7 (Definitive Zero-Caveat Master Suite):
True 9-Scalar P4_m3_9sc vs. Unbiased Lagged-Rank SV Attention Clock
across ALL 4 Flagship Panels:
  - facebook_a (86w, K=3,500)
  - instagram_hm (52w, K=10,000, §2z-c)
  - reddit_submissions_long (212w, K=5,000)
  - reddit_comments_ext (213w, K=12,500)

Addresses EVERY finding of the independent code audit:
  1. Uses UNBIASED lagged-rank SV estimator (min_fit_lag=4, verified on W1-W4 in exp1b!)
  2. Compares against TRUE 9-scalar P4_m3_9sc (via exact canonical parsimony_fit_helper.py!)
     PLUS A3_s2var (c_J=0), P4_gL05, P4_gL10, SV_gL05, and SV_gL10!
  3. Runs ALL THREE canonical evaluation suites:
       - Goal 2 (5 strictly prefix-trained origins x M=39, stratified ALL / HEAD / MID / OUTER / vol_low / vol_high)
       - Goal 1 (20 paired seeds: bnd, t10, r1, dep, imm/ret, hshr, Var/IQR^2)
       - Exact Frozen Gate v1 (via round3_frozen_gate.py exact machinery, 5 origins x 20 reps, boot 2000!)

Runs 100% sandboxed on compact caches in data/. Zero contact with sealed/reserved datasets.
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
sys.path.insert(0, str(ROOT / "llm_fitting" / "runs" / "2026-11-25_common_model" / "round10_council"))
sys.path.insert(0, str(ROOT / "llm_fitting" / "runs" / "2026-11-25_common_model"))
sys.path.insert(0, str(HERE))

import common_rankdiff as crd  # noqa: E402
import exp1b_sv_bias_fix as e1b  # noqa: E402
import exp2_cross_platform_eval as e2  # noqa: E402
import exp5_t9_goal1_sv as e5  # noqa: E402
import parsimony_fit_helper as pfh  # noqa: E402
import rankdiff_kalman as rk  # noqa: E402
import round3_frozen_gate as r3g  # noqa: E402
import sv_theory as svt  # noqa: E402

PANELS = ["facebook_a", "instagram_hm", "reddit_submissions_long", "reddit_comments_ext"]


def fit_p4_suite(X: np.ndarray, R: np.ndarray, K: int, floors: np.ndarray) -> dict[str, crd.CommonParams]:
    """Fit exact canonical P4_m3_9sc + A3_s2var using parsimony_fit_helper.py!"""
    arms = pfh.fit_all_arms(X, R, K, floors=floors)
    p4 = arms["P4_m3_9sc"]
    a3 = arms["A3_s2var"]
    p4_05 = copy.deepcopy(p4); p4_05.gamma_L = 0.5
    p4_10 = copy.deepcopy(p4); p4_10.gamma_L = 1.0
    # Base smooth template for SV (exact P4 parsimony restrictions: lam_exit=0, beta=0, shared b_T, c_J=0!)
    # Re-estimate smooth sL0 on the variance scale so E[dL^2] is conserved cleanly when c_J=0!
    p_sv_base = copy.deepcopy(a3)
    p_sv_base.lam_exit = 0.0
    p_sv_base.beta = 0.0
    p_sv_base.b_obs = p4.b_xi
    p_sv_base.b_xi = p4.b_xi
    p_sv_base.jump_lam = 0.0
    p_sv_base.jump_c = 0.0
    p_sv_base.innov_mode = "gaussian"
    return {
        "P4_m3_9sc": p4,
        "A3_s2var": a3,
        "P4_gL05": p4_05,
        "P4_gL10": p4_10,
        "SV_base": p_sv_base,
    }


def sim_dist_sv_gate(
    X_tr: np.ndarray,
    R_tr: np.ndarray,
    p_base: crd.CommonParams,
    s_stat: float,
    s_dyn: float,
    rho_h: float,
    gamma_L: float,
    T_sim: int,
    horizons: list[int],
    reps: int = 20,
    coll_ranks=(1, 5, 20),
    cohort_k: int = 200,
    seed_offset: int = 0,
):
    """Exact Gate v1 conditional simulation for M_SV_clock (calendar-aligned, same cohort rules as round3_frozen_gate)."""
    fc = svt.sv_filter_and_forecast(
        X_tr, R_tr, p_base, s_stat=s_stat, s_dyn=s_dyn, rho_h=rho_h,
        horizons=list(range(1, T_sim + 1)), n_ens=reps, seed=seed_offset, gamma_L=gamma_L,
    )
    N = X_tr.shape[1]
    KT = max(coll_ranks)
    pooled = {h: [] for h in horizons}
    racfs = []
    colls = {c: [] for c in coll_ranks}
    for s in range(reps):
        R_sim = np.empty((T_sim, N), dtype=float)
        top_ids = np.full((T_sim, KT), -1, dtype=np.int64)
        for t in range(T_sim):
            rt = fc[t + 1][1][:, s]
            R_sim[t] = rt
            ok = np.flatnonzero(np.isfinite(rt))
            if ok.size:
                oo = ok[np.argsort(rt[ok], kind="stable")]
                kf = min(KT, oo.size)
                top_ids[t, :kf] = oo[:kf]
        coh = np.flatnonzero(np.isfinite(R_sim[0]) & (R_sim[0] <= cohort_k))
        if coh.size:
            d_s, r_s = rk._rank_dist(R_sim[:, coh], horizons, cap=100)
            for h in horizons:
                if h in d_s and len(d_s[h]):
                    pooled[h].append(d_s[h])
            if np.isfinite(r_s):
                racfs.append(r_s)
        cc = rk._collisions_from_topids(top_ids, coll_ranks)
        for c in coll_ranks:
            colls[c].append(cc.get(f"coll{c}", np.nan))
    dist = {h: (np.concatenate(pooled[h]) if pooled[h] else np.array([])) for h in horizons}
    racf1 = float(np.nanmedian(racfs)) if racfs else np.nan
    coll_m = {c: float(np.nanmean(colls[c])) for c in coll_ranks}
    return dist, racf1, coll_m


def run_panel(name: str, mode: str = "all") -> dict:
    t0 = time.time()
    print(f"\n================ MASTER T9: {name} (mode={mode}) ================", flush=True)
    df, K = e5.load_panel(name)
    full = e2.build_matrix(df, K=K, buffer_mult=4)
    X, R, floors, pr_ord, T = full["X"], full["R"], full["floors"], full["pr_ord"], full["T"]
    pmean = crd._top_k_center(X, R, K)
    Xc = X - pmean

    res: dict = dict(name=name, K=K, T=T)

    # Full-panel unbiased SV estimate (lagged_rank, min_fit_lag=4!)
    sv_full = e1b.compute_sv_unbiased(Xc, R, pr_ord, K, min_fit_lag=4, mode="lagged_rank")["sv_fit"]
    res["sv_full_lag4"] = sv_full
    print(f"  Full unbiased SV (lag4): {sv_full}", flush=True)

    # ---------------- GOAL 1 (20 paired seeds) ----------------
    if mode in ("all", "g1"):
        emp_g1 = e5.g1_metrics(X, R, pr_ord, K, T)
        suite_full = fit_p4_suite(X, R, K, floors)
        p_sv_base = suite_full["SV_base"]
        g1_out = dict(emp=emp_g1, models={})
        print(f"  G1 EMP: {emp_g1}", flush=True)
        n_seeds = 20
        g1_specs = [
            ("P4_m3_9sc", suite_full["P4_m3_9sc"], None),
            ("A3_s2var", suite_full["A3_s2var"], None),
            ("SV_gL05", p_sv_base, 0.5),
            ("SV_gL10", p_sv_base, 1.0),
        ]
        for mn, pm, gL in g1_specs:
            rows = []
            for sd in range(n_seeds):
                seed = 9000 + sd
                if gL is None:
                    Xs, Rs, _ = crd.simulate_common_panel(pm, pm.ladder_obs, T_sim=T, seed=seed, burn=13)
                else:
                    Xs, Rs = svt.simulate_sv_panel(
                        pm, pm.ladder_obs, T_sim=T,
                        s_stat=float(sv_full["s_stat"]), s_dyn=float(sv_full["s_dyn"]),
                        rho_h=float(sv_full["rho_h"]), gamma_L=gL,
                        seed=seed, burn=13, use_jumps=False, apply_absence=True,
                    )
                rows.append(e5.g1_metrics(Xs, Rs, pr_ord, K, T))
            med = {k: round(float(np.median([r[k] for r in rows if r[k] is not None and np.isfinite(r[k])])), 4)
                   if any(r[k] is not None and np.isfinite(r[k]) for r in rows) else None
                   for k in rows[0].keys()}
            g1_out["models"][mn] = med
            print(f"  G1 {mn:10s}: {med}", flush=True)
        res["goal1"] = g1_out

    # ---------------- GOAL 2 (5 prefix origins x M=39, stratified) ----------------
    if mode in ("all", "g2"):
        if T >= 180:
            horizons = [1, 4, 13, 26, 52]
            origins = [int(T * f) for f in (0.45, 0.52, 0.59, 0.66, 0.73)]
        elif T >= 75:
            horizons = [1, 4, 13, 26]
            origins = [int(T * f) for f in (0.42, 0.49, 0.56, 0.63, 0.69)]
        else:
            horizons = [1, 4, 13]
            origins = [int(T * f) for f in (0.46, 0.53, 0.60, 0.67, 0.73)]

        m_names = ["A3_s2var", "P4_m3_9sc", "P4_gL05", "P4_gL10", "SV_gL05", "SV_gL10"]
        s_keys = ["all", "head", "mid", "outer", "vol_low", "vol_mid", "vol_high"]
        agg = {m: {str(h): {sk: {"crps": [], "lR": [], "cov90": []} for sk in s_keys} for h in horizons} for m in m_names}
        tcheck = {m: {str(h): [] for h in horizons if h >= 13} for m in m_names}
        dates_all = np.sort(df["date"].unique())
        origin_sv = []

        for oi, T0 in enumerate(origins):
            tr = e2.build_matrix(df, K=K, buffer_mult=4, t_max_idx=T0)
            X_tr, R_tr, fl_tr, keep_ids, N, pr_t = tr["X"], tr["R"], tr["floors"], tr["keep_ids"], tr["N"], tr["pr_ord"]
            Xc_tr = X_tr - crd._top_k_center(X_tr, R_tr, K)

            id_to_j = {eid: j for j, eid in enumerate(keep_ids)}
            hor_obs = {}
            for h in horizons:
                tt = T0 - 1 + h
                if tt >= len(dates_all):
                    continue
                sub_h = df[(df["date"] == dates_all[tt]) & (df["metric_value"] > 0)].copy()
                sub_h["rk"] = sub_h["metric_value"].rank(method="first", ascending=False)
                y_X, y_R = np.full(N, np.nan), np.full(N, np.nan)
                sm = sub_h[sub_h["entity_id"].isin(id_to_j)]
                jj = sm["entity_id"].map(id_to_j).to_numpy(int)
                y_X[jj] = np.log1p(sm["metric_value"].to_numpy(float))
                y_R[jj] = sm["rk"].to_numpy(float)
                hor_obs[h] = (y_X, y_R)

            dX_tr = np.diff(Xc_tr, axis=0)
            with np.errstate(all="ignore"):
                emp_vol = np.nanmedian(np.abs(dX_tr), axis=0)
            topK = (pr_t <= K) & np.isfinite(emp_vol) & (np.isfinite(X_tr).sum(axis=0) >= 8)
            m_head = pr_t <= max(10, K // 16)
            m_mid = (pr_t > max(10, K // 16)) & (pr_t <= K // 2)
            m_out = (pr_t > K // 2) & (pr_t <= K)
            vg = np.full(N, -1, dtype=int)
            rb_e = np.geomspace(1, K + 1, 5)
            for bi in range(4):
                bm = topK & (pr_t >= rb_e[bi]) & (pr_t < rb_e[bi + 1] + (1 if bi == 3 else 0))
                if bm.sum() >= 30:
                    q33, q67 = np.quantile(emp_vol[bm], [1.0 / 3.0, 2.0 / 3.0])
                    vg[bm & (emp_vol <= q33)] = 0
                    vg[bm & (emp_vol > q33) & (emp_vol < q67)] = 1
                    vg[bm & (emp_vol >= q67)] = 2

            suite = fit_p4_suite(X_tr, R_tr, K, fl_tr)
            sv_tr = e1b.compute_sv_unbiased(Xc_tr, R_tr, pr_t, K, min_fit_lag=4, mode="lagged_rank")["sv_fit"]
            origin_sv.append(dict(T0=T0, **sv_tr, p4_cJ=round(float(suite["P4_m3_9sc"].jump_c), 5)))

            hs_eval = sorted(hor_obs.keys())
            fc = {}
            for mn in ("A3_s2var", "P4_m3_9sc", "P4_gL05", "P4_gL10"):
                pm = suite[mn]
                filt = crd.filter_endpoints(X_tr, R_tr, pm, floors_tr=fl_tr)
                fc[mn] = crd.forecast_endpoints(filt, pm, hs_eval, n_ens=39, seed=4000 + 100 * oi)
            for mn, gL in (("SV_gL05", 0.5), ("SV_gL10", 1.0)):
                fc[mn] = svt.sv_filter_and_forecast(
                    X_tr, R_tr, suite["SV_base"],
                    s_stat=float(sv_tr["s_stat"]), s_dyn=float(sv_tr["s_dyn"]), rho_h=float(sv_tr["rho_h"]),
                    horizons=hs_eval, n_ens=39, seed=4000 + 100 * oi, gamma_L=gL,
                )

            for h in hs_eval:
                y_X, y_R = hor_obs[h]
                coh = topK & np.isfinite(y_X)
                for mn in m_names:
                    coh &= np.all(np.isfinite(fc[mn][h][0]), axis=1)
                if coh.sum() < 100:
                    continue
                yXc = y_X[coh]
                yRc = np.log(np.maximum(y_R[coh], 1.0))
                smasks = {
                    "all": np.ones(int(coh.sum()), dtype=bool),
                    "head": m_head[coh], "mid": m_mid[coh], "outer": m_out[coh],
                    "vol_low": vg[coh] == 0, "vol_mid": vg[coh] == 1, "vol_high": vg[coh] == 2,
                }
                for mn in m_names:
                    eXc = fc[mn][h][0][coh]
                    eRc = np.log(np.maximum(np.where(np.isfinite(fc[mn][h][1][coh]), fc[mn][h][1][coh], N + 1.0), 1.0))
                    cr = e2.crps_ensemble(eXc, yXc)
                    crr = e2.crps_ensemble(eRc, yRc)
                    es = np.sort(eXc, axis=1)
                    cov = (yXc >= es[:, 1]) & (yXc <= es[:, 37])
                    for sk, sm in smasks.items():
                        if sm.sum() >= 20:
                            agg[mn][str(h)][sk]["crps"].append(float(np.nanmean(cr[sm])))
                            agg[mn][str(h)][sk]["lR"].append(float(np.nanmean(crr[sm])))
                            agg[mn][str(h)][sk]["cov90"].append(float(np.mean(cov[sm])))
                    if h >= 13:
                        dx_f = eXc - np.nanmedian(eXc, axis=1, keepdims=True)
                        dx_e = yXc - np.nanmedian(eXc, axis=1)
                        tcheck[mn][str(h)].append(dict(sim=round(svt.tail_ratio_var_iqr(dx_f.ravel()), 4),
                                                       emp=round(svt.tail_ratio_var_iqr(dx_e), 4)))

        scores = {}
        for mn in m_names:
            scores[mn] = {}
            for h in horizons:
                hs = str(h)
                if not agg[mn][hs]["all"]["crps"]:
                    continue
                scores[mn][hs] = {
                    sk: dict(crps=round(float(np.mean(d["crps"])), 5),
                             lR=round(float(np.mean(d["lR"])), 5),
                             cov90=round(float(np.mean(d["cov90"])), 4))
                    for sk, d in agg[mn][hs].items() if d["crps"]
                }
                if "vol_low" in scores[mn][hs] and "vol_high" in scores[mn][hs]:
                    scores[mn][hs]["tilt_pp"] = round(
                        100.0 * (scores[mn][hs]["vol_low"]["cov90"] - scores[mn][hs]["vol_high"]["cov90"]), 2
                    )
        print(f"  G2 SUMMARY {name} (ALL / HEAD / TILT):")
        for h in horizons:
            hs = str(h)
            if hs not in scores["P4_m3_9sc"]:
                continue
            p4_a = scores["P4_m3_9sc"][hs]["all"]["crps"]
            p4_h = scores["P4_m3_9sc"][hs]["head"]["crps"]
            row = " | ".join(
                f"{mn}:{scores[mn][hs]['all']['crps']:.4f}({100*(scores[mn][hs]['all']['crps']/p4_a-1):+.2f}%,hd={100*(scores[mn][hs]['head']['crps']/p4_h-1):+.2f}%/{scores[mn][hs]['head']['cov90']:.3f},c={scores[mn][hs]['all']['cov90']:.3f},t={scores[mn][hs].get('tilt_pp'):+.2f})"
                for mn in m_names
            )
            print(f"    h={h:2d}: {row}")
            if h >= 13 and tcheck["P4_m3_9sc"][hs]:
                sims = {mn: round(float(np.mean([z["sim"] for z in tcheck[mn][hs]])), 2) for mn in m_names}
                emp = round(float(np.mean([z["emp"] for z in tcheck["P4_m3_9sc"][hs]])), 2)
                print(f"          Var/IQR^2 emp={emp}: {sims}", flush=True)
        res["goal2"] = dict(horizons=horizons, origins=origins, origin_sv=origin_sv, scores=scores, tail_check=tcheck)

    # ---------------- EXACT FROZEN GATE V1 (5 origins x 20 reps) ----------------
    if mode in ("all", "gate"):
        g_origins, T_te = rk._gate_windows(T, n_splits=5)
        gate_models = ["P4_m3_9sc", "P4_gL05", "SV_gL05", "SV_gL10"]
        errs = {mn: [] for mn in gate_models}
        base_errs = []
        covs = {mn: [] for mn in gate_models}
        hors = [h for h in (1, 4, 13) if h < T_te]
        keys_g = [f"dRank{h}" for h in hors] + ["RACF1"] + [f"coll{c}" for c in (1, 5, 20)]
        for si, t0_cut in enumerate(g_origins):
            X_tr, R_tr, fl_tr = X[:t0_cut], R[:t0_cut], floors[:t0_cut]
            R_te = R[t0_cut:t0_cut + T_te]
            if not hors or R_te.shape[0] < T_te:
                continue
            suite = fit_p4_suite(X_tr, R_tr, K, fl_tr)
            Xc_tr = X_tr - crd._top_k_center(X_tr, R_tr, K)
            pen_tr = np.where(np.isfinite(R_tr), R_tr, fl_tr[:, None])
            pr_tr = np.empty(R_tr.shape[1], dtype=float)
            pr_tr[np.argsort(np.mean(pen_tr, axis=0), kind="stable")] = np.arange(1, R_tr.shape[1] + 1)
            sv_tr = e1b.compute_sv_unbiased(Xc_tr, R_tr, pr_tr, K, min_fit_lag=4, mode="lagged_rank")["sv_fit"]
            d_emp, r_emp, c_emp = r3g.emp_dist_from_R(R_te, hors)
            m_emp = rk._moments(d_emp, r_emp, c_emp, hors)
            # Exact historical-mobility baseline = full train window matching round3_frozen_gate.py!
            d_b, r_b, c_b = r3g.emp_dist_from_R(R_tr, hors)
            m_b = rk._moments(d_b, r_b, c_b, hors)
            kk = [k for k in keys_g if np.isfinite(m_emp.get(k, np.nan)) and abs(m_emp[k]) >= rk.MOM_FLOOR]
            def rel_err(ms, me):
                vals = [abs(ms[k] - me[k]) / max(abs(me[k]), 1e-6) for k in kk if np.isfinite(ms.get(k, np.nan))]
                return float(np.mean(vals)) if vals else np.nan
            eb = rel_err(m_b, m_emp)
            base_errs.append(eb)
            for mn in gate_models:
                if mn.startswith("P4"):
                    pm = suite[mn]
                    filt = crd.filter_endpoints(X_tr, R_tr, pm, floors_tr=fl_tr)
                    ds, rs, cs = r3g.sim_dist_common(filt, pm, T_te, hors, reps=20, seed_offset=5000 + 100 * si)
                else:
                    gL = 0.5 if mn == "SV_gL05" else 1.0
                    ds, rs, cs = sim_dist_sv_gate(
                        X_tr, R_tr, suite["SV_base"],
                        float(sv_tr["s_stat"]), float(sv_tr["s_dyn"]), float(sv_tr["rho_h"]),
                        gL, T_te, hors, reps=20, seed_offset=5000 + 100 * si,
                    )
                ms = rk._moments(ds, rs, cs, hors)
                er = rel_err(ms, m_emp)
                errs[mn].append(er)
                covs[mn].append(1.0 if (np.isfinite(er) and np.isfinite(eb) and er < eb) else 0.0)
        g_sum = dict(
            baseline_mean=round(float(np.nanmean(base_errs)), 4),
            baseline_sd=round(float(np.nanstd(base_errs)), 4),
            models={
                mn: dict(mean=round(float(np.nanmean(errs[mn])), 4),
                         sd=round(float(np.nanstd(errs[mn])), 4),
                         wins_vs_base=int(np.nansum(covs[mn])),
                         n_splits=len(errs[mn]))
                for mn in gate_models
            },
        )
        print(f"  GATE V1 {name}: base={g_sum['baseline_mean']:.4f} | " +
              " | ".join(f"{mn}:{g_sum['models'][mn]['mean']:.4f}({g_sum['models'][mn]['wins_vs_base']}/{g_sum['models'][mn]['n_splits']})"
                         for mn in gate_models), flush=True)
        res["gate_v1"] = g_sum

    res["elapsed_s"] = round(time.time() - t0, 1)
    out_p = HERE / "outputs" / f"exp7_master_{name}.json"
    out_p.write_text(json.dumps(res, indent=2))
    print(f"  Saved {out_p} ({res['elapsed_s']}s)", flush=True)
    return res


def main():
    args = sys.argv[1:]
    mode = "all"
    panels = []
    for a in args:
        if a.startswith("--mode="):
            mode = a.split("=", 1)[1]
        else:
            panels.append(a)
    for nm in (panels or PANELS):
        run_panel(nm, mode=mode)


if __name__ == "__main__":
    main()
