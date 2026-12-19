#!/usr/bin/env python3
"""Is the model's X_cond really conditional on presence?  (fork C diagnostic, 2026-12-17; development data
only; not a gate evaluation and no change to any registered harness.)

round3_gold_benchmark._forecast_exact_single_pass returns, for every draw, X_cond = x_unmasked - med_m,
the draw's unmasked level whether or not the model's own logistic absence mask hides the entity in that
draw ("alive" there refers to buffer exit, not to absence).  The truth it is scored against exists only
for entities observed at T0-1+h.  When absence depends on the latent rank (b_abs != 0), the draws in
which the entity would be absent are the low ones, so the ensemble is not P(X | observed) but P(X).
The GBM's targets are observed values, so it forecasts P(X | observed) by construction.

This script re-runs the P4_m3_9sc forecast at Suite A's origins and seeds with a copy of
_forecast_exact_single_pass that also records the absence mask, and scores two ensembles against the
same truth on the same cohort strata:
  P4        all 39 draws (Suite A's X_cond, bit-identical);
  P4_pres   only the draws in which the entity is observed at T0-1+h (fair CRPS with that entity's own
            member count; entities with fewer than 10 present draws keep all draws).
It reports the mean share of absent draws, X-CRPS for both, and the paired per-origin relative difference.

Second check in the same pass (momentum the model does not carry): at each origin, the cross-sectional
OLS slope and Spearman correlation of P4's analytic-Kalman-point residual y - point (all cohort,
truth-observed) on the entity's past change in centred log activity over 4 and over 13 weeks
(forward-filled levels, Xff(T0-1) - Xff(T0-1-k)).  A positive slope means past movers keep moving
beyond what the model's filter predicts (trend persistence); a negative slope means more reversal than
the model predicts.

    python -u diagnose_presence_conditioning.py [--panels a,b]
"""
from __future__ import annotations

import argparse
import json
import math
import sys
import time
from pathlib import Path

import numpy as np
from scipy.stats import spearmanr, t as t_dist

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
sys.path.insert(0, str(ROOT / "llm_fitting"))
sys.path.insert(0, str(ROOT / "llm_fitting/runs/2026-11-25_common_model"))
sys.path.insert(0, str(ROOT / "llm_fitting/runs/2026-11-25_common_model/round10_council"))
sys.path.insert(0, str(HERE))

import common_rankdiff as cr  # noqa: E402
import round3_gold_benchmark as gold  # noqa: E402
from eval_gbm_dev import build_origin, fit_model_arms  # noqa: E402

N_ENS = 39


def forecast_with_presence(filt, p, horizons, n_ens, seed):
    """Copy of gold._forecast_exact_single_pass (same draws, same RNG streams) that also returns the
    model's own presence mask of each draw at each horizon."""
    H_max = max(horizons)
    hor_set = set(horizons)
    L_hat, xi_hat = filt["L_hat"], filt["xi_hat"]
    P11, P12, P22 = filt["P11"], filt["P12"], filt["P22"]
    v_hat, post_s_v = filt["v_hat"], filt["post_s_v"]
    N = L_hat.size
    use_4 = "P4" in filt
    if use_4:
        chol4 = np.linalg.cholesky(filt["P4"] + 1e-10 * np.eye(4)[None, :, :])
        d_hat, s_hat = filt["d_hat"], filt["s_hat"]
        s_sc = filt.get("s_scale", np.ones(N))
        has_d = p.decline_var > 0.0
        has_s = (p.surge_lam > 0.0) and (p.surge_mu > 0.0) and (p.surge_rho > 0.0)
        sd_d = math.sqrt(p.decline_var) if has_d else 0.0
        s_mean = cr._surge_mean(p.surge_lam, p.surge_mu, p.surge_rho) if has_s else 0.0
    else:
        c11 = np.sqrt(np.maximum(P11, 1e-10))
        c21 = P12 / c11
        c22 = np.sqrt(np.maximum(P22 - c21 * c21, 1e-10))
    out_X = {h: np.empty((N, n_ens)) for h in horizons}
    out_P = {h: np.ones((N, n_ens), dtype=bool) for h in horizons}
    p_noexit = cr.replace(p, lam_exit=0.0)

    def _draw_init(rng):
        if use_4:
            draw = np.einsum("nij,nj->ni", chol4, rng.standard_normal((N, 4)))
            L_i = L_hat + draw[:, 0]
            xi_i = xi_hat + draw[:, 1]
            d_i = np.clip(d_hat + draw[:, 2], -2.8 * sd_d, 2.8 * sd_d) if has_d else None
            if has_s:
                s_i = np.maximum((s_hat + draw[:, 3]) / np.maximum(s_sc, 1e-4) + s_mean, 0.0)
            else:
                s_i = None
        else:
            z1, z2 = rng.standard_normal(N), rng.standard_normal(N)
            L_i = L_hat + c11 * z1
            xi_i = xi_hat + c21 * z1 + c22 * z2
            d_i, s_i = None, None
        if p.s_vol > 0.02:
            lv = np.log(v_hat) - 0.5 * (post_s_v ** 2) + post_s_v * np.clip(rng.standard_normal(N), -2.0, 2.0)
            v_i = np.exp(np.clip(lv, -2.5 * p.s_vol, 2.5 * p.s_vol))
        else:
            v_i = np.ones(N)
        return L_i, xi_i, v_i, d_i, s_i

    orig_ids = np.arange(N, dtype=np.int64)
    for m in range(n_ens):
        rng = np.random.default_rng(seed + m)
        L_i, xi_i, v_i, d_i, s_i = _draw_init(rng)
        st = cr.CommonState(p, L_i, rng, xi0=xi_i, v0=v_i, d0=d_i, s0=s_i)
        rng_surv = np.random.default_rng(seed + 100000 + m)
        L_s, xi_s, v_s, d_s, s_s = _draw_init(rng_surv)
        st_surv = cr.CommonState(p_noexit, L_s, rng_surv, xi0=xi_s, v0=v_s, d0=d_s, s0=s_s)
        for step_h in range(1, H_max + 1):
            x_unm = st.step(apply_absence=False)
            x_surv = st_surv.step(apply_absence=False)
            if p.a_abs > -7.5:
                _, zp = st._ranks_and_z()
                absent = rng.random(N) < cr.p_abs_of(p, zp)
                x_obs = np.where(absent, np.nan, x_unm)
            else:
                x_obs = x_unm
            if step_h in hor_set:
                alive = st.ids == orig_ids
                ok = np.flatnonzero(np.isfinite(x_obs))
                if ok.size:
                    ord_ok = ok[np.argsort(-x_obs[ok], kind="stable")]
                    med_m = float(np.median(x_obs[ord_ok[:min(p.K, ord_ok.size)]]))
                else:
                    med_m = float(np.nanmedian(x_unm))
                out_X[step_h][:, m] = np.where(alive, x_unm, x_surv) - med_m
                out_P[step_h][:, m] = np.where(alive, np.isfinite(x_obs), True)
    return out_X, out_P


def fair_crps_varM(y, ens, keep):
    """Fair CRPS with entity-specific member sets (keep: bool mask, >= 2 kept per row)."""
    out = np.empty(y.size)
    Mk = keep.sum(axis=1)
    for M in np.unique(Mk):
        rows = np.flatnonzero(Mk == M)
        e = np.where(keep[rows], ens[rows], np.nan)
        e = np.sort(e, axis=1)[:, :M]  # NaN sort last
        out[rows] = gold.fair_ensemble_crps(y[rows], e)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--panels", default=",".join(gold.PANELS.keys()))
    a = ap.parse_args()
    res = {"panels": {}}
    outp = HERE / "presence_conditioning.json"
    for pn in a.panels.split(","):
        cfg = gold.PANELS[pn]
        data, sb = gold.load_cached(pn)
        X, R, floors, K = data["X"], data["R"], data["floors"], int(data["K"])
        T, N = X.shape
        hz = list(cfg["horizons"])
        min_train = 78 if T >= 180 else (36 if T >= 80 else 22)
        origins = np.unique(np.round(np.linspace(min_train, T - max(hz) - 1, 5)).astype(int)).tolist()
        med_K = np.array([np.nanmedian(X[t, np.isfinite(R[t]) & (R[t] <= K)]) for t in range(T)])
        Xr = X - med_K[:, None]
        rows = []
        for oi, T0 in enumerate(origins):
            t1 = time.time()
            X_tr, R_tr, fl_tr, pr_ord, cohorts = build_origin(X, R, floors, K, T0)
            p = fit_model_arms(X_tr, R_tr, K, fl_tr, sb if cfg["spec_b"] else None)["P4_m3_9sc"]
            filt = cr.filter_endpoints(X_tr, R_tr, p)
            ex, pres = forecast_with_presence(filt, p, hz, N_ENS, 9000 + 100 * oi)
            Xff = (X_tr - med_K[:T0, None]).copy()
            for tt in range(1, T0):
                mm = ~np.isfinite(Xff[tt])
                Xff[tt, mm] = Xff[tt - 1, mm]
            past = {k: Xff[T0 - 1] - Xff[T0 - 1 - k] for k in (4, 13)}
            r_o = {}
            for h in hz:
                y_full = Xr[T0 - 1 + h]
                r_o[str(h)] = {}
                for s, idx in cohorts.items():
                    ix = idx[np.isfinite(y_full[idx])]
                    if ix.size < 10:
                        continue
                    y = y_full[ix]
                    e = ex[h][ix]
                    keep = pres[h][ix]
                    keep = np.where(keep.sum(axis=1, keepdims=True) >= 10, keep, True)
                    c_all = float(np.mean(gold.fair_ensemble_crps(y, e)))
                    c_pres = float(np.mean(fair_crps_varM(y, e, keep)))
                    r_o[str(h)][s] = dict(absent_share=float(1.0 - pres[h][ix].mean()), crps_all=c_all,
                                          crps_pres=c_pres, rel_pct=100.0 * (c_pres - c_all) / c_all,
                                          truth_absent_share=float(1.0 - np.isfinite(y_full[idx]).mean()))
                ix = cohorts["all"][np.isfinite(y_full[cohorts["all"]])]
                kal = gold._analytical_kalman_point(filt, p, h, float(med_K[T0 - 1]))
                resid = y_full[ix] - kal[ix]
                mom = {}
                for k, pc in past.items():
                    xk = pc[ix]
                    okk = np.isfinite(xk) & np.isfinite(resid)
                    xc = xk[okk] - xk[okk].mean()
                    slope = float(np.sum(xc * (resid[okk] - resid[okk].mean())) / np.sum(xc * xc))
                    rho = float(spearmanr(xk[okk], resid[okk]).correlation)
                    mom[f"k{k}"] = dict(slope=slope, spearman=rho, n=int(okk.sum()))
                r_o[str(h)]["momentum_resid"] = mom
            rows.append(r_o)
            print(f"{pn} o{oi} T0={T0} [{time.time() - t1:.0f}s]: " + " | ".join(
                f"h={h}: absent draws {r_o[str(h)]['all']['absent_share']:.3f} (truth {r_o[str(h)]['all']['truth_absent_share']:.3f}), "
                f"CRPS {r_o[str(h)]['all']['crps_all']:.4f} -> {r_o[str(h)]['all']['crps_pres']:.4f} ({r_o[str(h)]['all']['rel_pct']:+.2f}%)"
                for h in hz), flush=True)
        t90 = float(t_dist.ppf(0.90, df=max(len(rows) - 1, 1)))
        summ = {}
        for h in hz:
            summ[str(h)] = {}
            for s in [k for k in rows[0][str(h)] if k != "momentum_resid" and all(k in r[str(h)] for r in rows)]:
                rel = np.array([r[str(h)][s]["rel_pct"] for r in rows])
                se = float(np.std(rel, ddof=1) / math.sqrt(rel.size)) if rel.size > 1 else float("nan")
                summ[str(h)][s] = dict(rel_pct=float(rel.mean()), lb90=float(rel.mean() - t90 * se),
                                       ub90=float(rel.mean() + t90 * se),
                                       absent_share=float(np.mean([r[str(h)][s]["absent_share"] for r in rows])),
                                       truth_absent_share=float(np.mean([r[str(h)][s]["truth_absent_share"] for r in rows])))
        for h in hz:
            for k in ("k4", "k13"):
                sl = np.array([r[str(h)]["momentum_resid"][k]["slope"] for r in rows])
                rh = np.array([r[str(h)]["momentum_resid"][k]["spearman"] for r in rows])
                se = float(np.std(sl, ddof=1) / math.sqrt(sl.size)) if sl.size > 1 else float("nan")
                summ[str(h)][f"momentum_{k}"] = dict(slope=float(sl.mean()), lb90=float(sl.mean() - t90 * se),
                                                     ub90=float(sl.mean() + t90 * se), spearman=float(rh.mean()),
                                                     n_pos=int(np.sum(sl > 0)), n=int(sl.size))
        print(f"{pn} momentum of P4 residual on past change: " + "; ".join(
            f"h={h}: k13 slope {summ[str(h)]['momentum_k13']['slope']:+.3f} [{summ[str(h)]['momentum_k13']['lb90']:+.3f}, "
            f"{summ[str(h)]['momentum_k13']['ub90']:+.3f}] rho {summ[str(h)]['momentum_k13']['spearman']:+.3f}, "
            f"k4 slope {summ[str(h)]['momentum_k4']['slope']:+.3f} rho {summ[str(h)]['momentum_k4']['spearman']:+.3f}"
            for h in hz), flush=True)
        res["panels"][pn] = dict(origins=origins, per_origin=rows, summary=summ)
        outp.write_text(json.dumps(res, indent=1))
        print(f"{pn} summary (all): " + "; ".join(
            f"h={h}: {summ[str(h)]['all']['rel_pct']:+.2f}% [{summ[str(h)]['all']['lb90']:+.2f}, {summ[str(h)]['all']['ub90']:+.2f}], "
            f"absent draws {summ[str(h)]['all']['absent_share']:.3f} vs truth {summ[str(h)]['all']['truth_absent_share']:.3f}"
            for h in hz), flush=True)


if __name__ == "__main__":
    main()
