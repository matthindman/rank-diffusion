#!/usr/bin/env python3
"""Two-Arm Companion Benchmark: R0_rw_lasting (Main Text) & R5_neutral_wf_plus_layer (SI).

Implements the exact two surgical additions agreed across owner + Opus 5.5 + Astra 6.2
across Facebook Pages, Reddit Comments, and Reddit Submissions (strictly DEVELOPMENT
caches; zero contact with SEALED data):
  1. R0_rw_lasting            (1 sc, Main Text): 1-state driftless diffusion calibrated to
                               lasting sigma_L (exact same law & init as R0_rw_raw,
                               changing ONLY sigma_1w -> sigma_L). Completes the 3-row
                               'Why two timescales?' dilemma:
                               R0_rw_raw (1w) vs. R0_rw_lasting (lasting) vs. R1_gibrat_core (2-ts).
  2. R5_neutral_wf_plus_layer (7 sc, SI-only):   Mass-conserving Wright-Fisher neutral copying
                               (rank-K lasting-variance M_eff, mu_slide) WITH our shared
                               AR(1) passing wave + 1-week obs noise + absence + 2-state
                               Kalman initialization grafted on top (directly settling
                               Fable W1's missing-transient-layer caveat on R5).

Uses identical Goal 1 seeds (300..319), identical Goal 2 origins, cohorts, M=39, and
origin seeds (9000 + 100*oi), verifies P4_m3_9sc mean all-cohort X CRPS matches
rival_g2_results.json to < 1e-10 at every horizon, and saves JSONs cleanly.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
import time
from pathlib import Path
import numpy as np
from scipy.stats import t as t_dist

BASE = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE))
import rival_models_suite as rms

cr = rms.cr
gold = rms.gold
pfh = rms.pfh

PANELS = ["facebook_a", "reddit_comments_ext", "reddit_submissions_long"]
NEW_ARMS = [
    ("R0_rw_lasting", 1, "1-state driftless RW calibrated to lasting sigma_L (no transient/obs/abs/Kalman)"),
    ("R5_neutral_wf_plus_layer", 7, "Neutral Wright-Fisher + our shared 2-ts AR(1)+obs+absence+Kalman layer"),
]


def fit_two_arms(
    X_tr: np.ndarray, R_tr: np.ndarray, K: int, floors_tr: np.ndarray, spec_b: tuple | None = None
) -> dict:
    """Fit P4_m3_9sc (verification), R0_rw_lasting, and R5_neutral_wf_plus_layer from (X_tr, R_tr)."""
    T, N = X_tr.shape
    _, p_p4 = rms._fit_m0_and_p4_fast(X_tr, R_tr, K, floors_tr, spec_b)
    p_var_unr = cr.estimate_common(
        X_tr, R_tr, K=K, floors=floors_tr, spec_b=spec_b,
        refine_drift=False, innov_mode="gaussian", asymmetry=False, scale_moment="variance",
    )

    w_oct, in_k, _ = pfh._band_weights(X_tr, R_tr, K, floors_tr)
    diag = p_var_unr.diag
    band_z = np.asarray(diag["band_z"], float)
    band_level = np.asarray(diag["band_level"], float)
    sL2_b = np.asarray(diag["sL2_band"], float)
    vxi_b = np.asarray(diag["vxi_band"], float)
    so2_b = np.asarray(diag["so2_band"], float)
    dz_b = band_z - float(p_var_unr.z_K)

    if p_var_unr.spec_b_pinned:
        so_fl_b = np.exp(np.clip(p_var_unr.a_obs_floor + p_var_unr.b_obs_floor * dz_b, -6.0, 3.0))
        obs_src = np.maximum(so2_b - so_fl_b ** 2, 0.0)
    else:
        obs_src = so2_b

    ok_xi = in_k & np.isfinite(vxi_b) & (vxi_b > 1e-7)
    ok_ob = in_k & np.isfinite(obs_src) & (obs_src > 1e-7)
    a_xi_flat = float(np.sum(w_oct[ok_xi] * (0.5 * np.log(vxi_b[ok_xi]))) / max(float(np.sum(w_oct[ok_xi])), 1e-12)) if ok_xi.any() else float(p_var_unr.a_xi)
    a_obs_flat = float(np.sum(w_oct[ok_ob] * (0.5 * np.log(obs_src[ok_ob]))) / max(float(np.sum(w_oct[ok_ob])), 1e-12)) if ok_ob.any() else (-8.0 if p_var_unr.spec_b_pinned else float(p_var_unr.a_obs))

    lad = p_var_unr.ladder_obs
    lo_r, hi_r = max(1, int(K / 1.4)), min(N, int(K * 1.4))
    S_K = max(float(-np.polyfit(np.log(np.arange(lo_r, hi_r + 1)), lad[lo_r - 1:hi_r], 1)[0]), 0.15)

    sh = rms.SharedLayer(
        phi=float(p_var_unr.phi), a_xi=a_xi_flat, a_obs=a_obs_flat,
        a_abs=float(p_var_unr.a_abs), b_abs=float(p_var_unr.b_abs),
        spec_b_pinned=bool(p_var_unr.spec_b_pinned),
        a_obs_floor=float(p_var_unr.a_obs_floor), b_obs_floor=float(p_var_unr.b_obs_floor),
        K=int(K), N=int(N), L_K=float(p_var_unr.L_K), z_K=float(p_var_unr.z_K),
        u_lo=float(p_var_unr.u_lo), u_hi=float(p_var_unr.u_hi),
        ladder_obs=lad, S_K=S_K, sL2_b=sL2_b, band_level=band_level, w_oct=w_oct, in_k=in_k,
    )

    ok_L = in_k & np.isfinite(sL2_b) & (sL2_b > 1e-7) & np.isfinite(band_level)
    sigma_L_const = float(math.exp(0.5 * float(np.sum(w_oct[ok_L] * np.log(sL2_b[ok_L])) / max(float(np.sum(w_oct[ok_L])), 1e-12)))) if ok_L.any() else float(p_var_unr.sigma_L0)

    # Identical shared layer object as R1_gibrat_core
    p_r1 = rms._make_common_from_shared(p_var_unr, sh, sigma_L_const, 0.0, np.array([-14.0, 0.0]), np.array([0.0, 0.0]))

    # 1. R0_rw_lasting: exact same dict schema as R0_rw_raw, swapping sigma_1w -> sigma_L_const
    r0_lasting = dict(sigma_1w=sigma_L_const, K=K, N=N)

    # 2. R5_neutral_wf_plus_layer: exact R5 calibrator + shared layer p_r1
    r5_plus = rms.fit_r5_neutral_wf(X_tr, R_tr, floors_tr, K, sigma_L_const, lad)
    r5_plus.update(params_layer=p_r1, a_abs=sh.a_abs, b_abs=sh.b_abs, z_K=sh.z_K, K=K, N=N)

    return dict(
        P4_m3_9sc=p_p4,
        R0_rw_lasting=r0_lasting,
        R5_neutral_wf_plus_layer=r5_plus,
    )


def sim_r5_neutral_wf_plus_layer(fit: dict, L0: np.ndarray, T: int, seed: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Mass-conserving Wright-Fisher neutral copying + our shared AR(1) wave, 1w obs noise & absence mask."""
    rng = np.random.default_rng(seed)
    p: cr.CommonParams = fit["params_layer"]
    M = int(fit["M_eff"])
    mu = float(fit["mu"])
    tot_vol = float(fit["total_vol_med"])
    N = L0.size
    cap = 2 * N

    v_xi_0 = float(cr.v_xi_of(p, np.zeros(1))[0])
    sd_xi_0 = math.sqrt(max(v_xi_0, 0.0))
    sd_xi_in = math.sqrt(max(v_xi_0 * max(1.0 - p.phi * p.phi, 0.0), 0.0))

    A0 = np.expm1(np.clip(L0, 0.0, 40.0))
    p0 = A0 / max(float(np.sum(A0)), 1.0)
    c_init = rms._safe_multinomial(rng, M, p0)
    alive_idx = np.flatnonzero(c_init > 0)
    active_ids = alive_idx.astype(np.int64)
    active_cnt = c_init[alive_idx].astype(np.int64)
    active_xi = sd_xi_0 * rng.standard_normal(alive_idx.size)
    untracked_mass = 0
    next_id = N

    X_out = np.full((T, N), np.nan, float)
    R_out = np.full((T, N), np.nan, float)
    ids_out = np.full((T, N), -1, np.int64)

    for t in range(T):
        if t > 0:
            n_copy = int(rng.binomial(M, max(1.0 - mu, 0.0)))
            n_new = M - n_copy
            tot_prev = int(np.sum(active_cnt)) + untracked_mass
            if tot_prev > 0 and n_copy > 0:
                if untracked_mass > 0:
                    probs = np.empty(active_cnt.size + 1, float)
                    probs[:-1] = active_cnt / float(tot_prev)
                    probs[-1] = untracked_mass / float(tot_prev)
                    draws = rms._safe_multinomial(rng, n_copy, probs)
                    active_cnt = draws[:-1]
                    untracked_mass = int(draws[-1])
                else:
                    probs = active_cnt / float(tot_prev)
                    active_cnt = rms._safe_multinomial(rng, n_copy, probs)
            else:
                active_cnt = np.zeros_like(active_cnt)
                untracked_mass = 0

            keep = active_cnt > 0
            active_ids = active_ids[keep]
            active_cnt = active_cnt[keep]
            active_xi = p.phi * active_xi[keep] + sd_xi_in * rng.standard_normal(active_cnt.size)

            if n_new > 0:
                free = max(cap - active_ids.size, 0)
                add_n = min(n_new, free)
                if add_n > 0:
                    new_ids = np.arange(next_id, next_id + add_n, dtype=np.int64)
                    next_id += add_n
                    active_ids = np.concatenate([active_ids, new_ids])
                    active_cnt = np.concatenate([active_cnt, np.ones(add_n, dtype=np.int64)])
                    active_xi = np.concatenate([active_xi, sd_xi_0 * rng.standard_normal(add_n)])
                untracked_mass += (n_new - add_n)

            if active_ids.size > cap:
                ord_c = np.argsort(-active_cnt, kind="stable")
                untracked_mass += int(np.sum(active_cnt[ord_c[cap:]]))
                active_ids = active_ids[ord_c[:cap]]
                active_cnt = active_cnt[ord_c[:cap]]
                active_xi = active_xi[ord_c[:cap]]

        L_act = np.log1p(tot_vol * (active_cnt / float(M)))
        ord_L = np.argsort(-L_act, kind="stable")
        rk_L = np.empty(active_cnt.size, float)
        rk_L[ord_L] = np.arange(1, active_cnt.size + 1, dtype=float)
        z_L = np.log(np.clip((rk_L - 0.5) / N, cr.Z_CLIP, 1.0))
        X_act = L_act + active_xi + cr.sigma_obs_of(p, z_L) * rng.standard_normal(active_cnt.size)

        p_abs = cr.p_abs_of(p, z_L)
        vis = rng.random(active_cnt.size) >= p_abs
        vis_idx = np.flatnonzero(vis)
        if vis_idx.size:
            o_vis = vis_idx[np.argsort(-X_act[vis_idx], kind="stable")]
            n_take = min(N, o_vis.size)
            sel = o_vis[:n_take]
            X_out[t, :n_take] = X_act[sel]
            R_out[t, :n_take] = np.arange(1, n_take + 1, dtype=float)
            ids_out[t, :n_take] = active_ids[sel]

    return X_out, R_out, ids_out


def forecast_r5_neutral_wf_plus_layer(fit: dict, X_tr: np.ndarray, R_tr: np.ndarray, horizons: list[int], n_ens: int, seed: int) -> dict:
    """Wright-Fisher neutral copying + our shared Kalman init, AR(1) wave, 1w obs noise & absence mask."""
    rng = np.random.default_rng(seed)
    p: cr.CommonParams = fit["params_layer"]
    N, K = int(fit["N"]), int(fit["K"])
    M = int(fit["M_eff"])
    mu = float(fit["mu"])
    tot_vol = float(fit["total_vol_med"])

    filt = cr.filter_endpoints(X_tr, R_tr, p)
    P11, P12, P22 = filt["P11"], filt["P12"], filt["P22"]
    c00 = np.sqrt(np.maximum(P11, 1e-12))
    c10 = P12 / c00
    c11 = np.sqrt(np.maximum(P22 - c10 * c10, 1e-12))
    v_xi_0 = float(cr.v_xi_of(p, np.zeros(1))[0])
    sd_xi_in = math.sqrt(max(v_xi_0 * max(1.0 - p.phi * p.phi, 0.0), 0.0))

    max_h = max(horizons)
    h_set = set(horizons)
    Xc_out = {h: np.empty((N, n_ens), float) for h in horizons}
    R_out = {h: np.empty((N, n_ens), float) for h in horizons}
    S_out = {h: np.empty((N, n_ens), float) for h in horizons}
    Ex_out = {h: np.zeros((N, n_ens), bool) for h in horizons}

    for m in range(n_ens):
        z0 = rng.standard_normal(N)
        z1 = rng.standard_normal(N)
        L_init = filt["L_hat"] + c00 * z0
        xi = filt["xi_hat"] + c10 * z0 + c11 * z1

        # Deterministic largest-remainder rounding of denoised lasting shares -> M tokens (no spurious h=0 noise)
        A_init = np.expm1(np.clip(L_init, 0.0, 40.0))
        p0 = A_init / max(float(np.sum(A_init)), 1.0)
        c_orig = np.floor(p0 * M).astype(np.int64)
        rem = M - int(np.sum(c_orig))
        if rem > 0:
            frac = p0 * M - c_orig
            k_rem = min(rem, N)
            top_rem = np.argpartition(-frac, k_rem - 1)[:k_rem]
            c_orig[top_rem] += 1
        ent_mass = 0

        for h in range(1, max_h + 1):
            n_copy = int(rng.binomial(M, max(1.0 - mu, 0.0)))
            n_new = M - n_copy
            tot_prev = int(np.sum(c_orig)) + ent_mass
            if tot_prev > 0 and n_copy > 0:
                if ent_mass > 0:
                    probs = np.empty(N + 1, float)
                    probs[:-1] = c_orig / float(tot_prev)
                    probs[-1] = ent_mass / float(tot_prev)
                    draws = rms._safe_multinomial(rng, n_copy, probs)
                    c_orig = draws[:-1]
                    ent_mass = int(draws[-1]) + n_new
                else:
                    probs = c_orig / float(tot_prev)
                    c_orig = rms._safe_multinomial(rng, n_copy, probs)
                    ent_mass = n_new
            else:
                c_orig = np.zeros(N, dtype=np.int64)
                ent_mass = M

            xi = p.phi * xi + sd_xi_in * rng.standard_normal(N)

            if h in h_set:
                alive = c_orig > 0
                L_lat = np.where(alive, np.log1p(tot_vol * (c_orig / float(M))), 0.0)
                ord_L = np.argsort(-L_lat, kind="stable")
                rk_L = np.empty(N, float)
                rk_L[ord_L] = np.arange(1, N + 1, dtype=float)
                z_L = np.log(np.clip((rk_L - 0.5) / N, cr.Z_CLIP, 1.0))

                x_cond = L_lat + xi + cr.sigma_obs_of(p, z_L) * rng.standard_normal(N)
                miss = (~alive) | (rng.random(N) < cr.p_abs_of(p, z_L))
                x_obs = np.where(miss, np.nan, x_cond)
                ok = np.flatnonzero(np.isfinite(x_obs))
                rk = np.full(N, np.nan, float)
                if ok.size:
                    o = ok[np.argsort(-x_obs[ok], kind="stable")]
                    rk[o] = np.arange(1, o.size + 1, dtype=float)
                    med_sim = float(np.median(x_obs[o[:min(K, o.size)]]))
                    A_obs = np.where(np.isfinite(x_obs), np.expm1(np.clip(x_obs, 0.0, 40.0)), 0.0)
                    tot_K_sim = max(float(np.sum(A_obs[o[:min(K, o.size)]])), 1.0)
                    S_out[h][:, m] = A_obs / tot_K_sim
                else:
                    med_sim = 0.0
                    S_out[h][:, m] = 0.0
                Xc_out[h][:, m] = x_cond - med_sim
                R_out[h][:, m] = rk
                Ex_out[h][:, m] = ~alive

    return rms._pack_forecast_dict(Xc_out, R_out, S_out, Ex_out, horizons)


def run_self_test():
    t0 = time.time()
    print("=== TWO-ARM COMPANION SELF-TEST ===", flush=True)
    rng = np.random.default_rng(77)
    T_s, N_s, K_s = 70, 400, 100
    lad_s = 12.0 - 0.85 * np.log(np.arange(1, N_s + 1))
    X_s = np.empty((T_s, N_s), float)
    L = lad_s.copy()
    xi = 0.3 * rng.standard_normal(N_s)
    for t in range(T_s):
        if t > 0:
            L = L + 0.08 * rng.standard_normal(N_s)
            xi = 0.7 * xi + 0.3 * math.sqrt(1.0 - 0.49) * rng.standard_normal(N_s)
        X_s[t] = L + xi + 0.25 * rng.standard_normal(N_s)
    R_s = rms._ranks_from_X(X_s)
    fl_s = np.full(T_s, float(N_s) + 1.0)
    fits = fit_two_arms(X_s[:50], R_s[:50], K_s, fl_s[:50], spec_b=None)
    cfg_s = dict(block=26, pres=0.75, W=13, H=26, gap=13, step=13, run_blk=26)

    for an, sc, _ in NEW_ARMS:
        if an == "R0_rw_lasting":
            Xs, Rs, ids = rms.sim_r0_rw_raw(fits[an], lad_s, T_s, seed=10)
            fc = rms.forecast_r0_rw_raw(fits[an], X_s[:50], R_s[:50], [1, 4, 13], 15, seed=20)
            st = rms.structure_stats_id_aware(Xs, Rs, K_s, cfg_s, ids=None)
        else:
            Xs, Rs, ids = sim_r5_neutral_wf_plus_layer(fits[an], lad_s, T_s, seed=10)
            fc = forecast_r5_neutral_wf_plus_layer(fits[an], X_s[:50], R_s[:50], [1, 4, 13], 15, seed=20)
            st = rms.structure_stats_id_aware(Xs, Rs, K_s, cfg_s, ids=ids)
        assert np.all(np.isfinite(fc[13]["X_cond"])), f"{an} non-finite X_cond!"
        print(f"  [PASS] {an:<26} ({sc} sc) | bnd={st['boundary_ratio']:.3f} t10={st['turnover']['10']:.3f} dep={st['dep_rate']:.4f}", flush=True)
    print(f"[Self-test passed in {time.time()-t0:.1f}s]", flush=True)


def run_goal1(panels: list[str], n_seeds: int = 20):
    t0 = time.time()
    out_path = BASE / ("companion_g1_" + "_".join(p.split("_")[0] for p in panels) + ".json" if len(panels) < 3 else "companion_g1_results.json")
    results = {"n_seeds": n_seeds, "arms": [a[0] for a in NEW_ARMS], "panels": {}}

    for pn in panels:
        tp = time.time()
        cfg = gold.PANELS[pn]
        data, sb = gold.load_cached(pn)
        X, R, fl, K = data["X"], data["R"], data["floors"], int(data["K"])
        T = X.shape[0]
        emp = rms.structure_stats_id_aware(X, R, K, cfg)
        fits = fit_two_arms(X, R, K, fl, spec_b=sb if cfg["spec_b"] else None)

        nb = T // cfg["block"]
        start = T - nb * cfg["block"]
        m_blk0 = gold.wmean(X, start, start + cfg["block"], min(cfg["pres"], 0.75))
        with np.errstate(all="ignore"):
            m_all = np.nanmean(X, axis=0)
        fill_v = float(np.nanmin(m_all))
        m_blk0 = np.where(np.isfinite(m_blk0), m_blk0, np.where(np.isfinite(m_all), m_all, fill_v))
        L0_obs = np.sort(m_blk0)[::-1]

        p_out = {
            "emp": emp,
            "sigma_L_const": float(fits["R0_rw_lasting"]["sigma_1w"]),
            "r5_M_eff": int(fits["R5_neutral_wf_plus_layer"]["M_eff"]),
            "r5_mu": float(fits["R5_neutral_wf_plus_layer"]["mu"]),
            "arms": {},
        }
        print(f"\n=== COMPANION GOAL 1: {pn} (sigma_L={p_out['sigma_L_const']:.4f}, {n_seeds} seeds) ===", flush=True)
        for an, sc, _ in NEW_ARMS:
            seed_stats = []
            L0_use = (
                L0_obs
                if an == "R0_rw_lasting"
                else cr.deconvolve_starting_ladder(fits[an]["params_layer"], m_blk0, block=cfg["block"], iters=5)
            )
            for sd in range(n_seeds):
                s_val = 300 + sd
                if an == "R0_rw_lasting":
                    Xs, Rs, ids = rms.sim_r0_rw_raw(fits[an], L0_use, T, s_val)
                    st = rms.structure_stats_id_aware(Xs, Rs, K, cfg, ids=None)
                else:
                    Xs, Rs, ids = sim_r5_neutral_wf_plus_layer(fits[an], L0_use, T, s_val)
                    st = rms.structure_stats_id_aware(Xs, Rs, K, cfg, ids=ids)
                seed_stats.append(st)
            agg = gold._agg_structure_sims(seed_stats)
            agg["frac_clipped_40"] = dict(median=float(np.median([s["frac_clipped_40"] for s in seed_stats])))
            p_out["arms"][an] = {"sc": sc, "agg": agg}
            tkeys = sorted(agg["turnover"].keys(), key=lambda x: int(x))
            k64, k4 = tkeys[1], tkeys[-2]
            print(
                f"  {an:<26} ({sc} sc) | bnd={agg['boundary_ratio']['median']:.3f} [{agg['boundary_ratio']['q05']:.2f},{agg['boundary_ratio']['q95']:.2f}] "
                f"t10={agg['turnover']['10']['median']:.3f} [{agg['turnover']['10']['q05']:.2f},{agg['turnover']['10']['q95']:.2f}] "
                f"k64={agg['turnover'][k64]['median']:.3f} k4={agg['turnover'][k4]['median']:.3f} "
                f"r1={agg['occ_change']['1']['median']:.3f} [{agg['occ_change']['1']['q05']:.2f},{agg['occ_change']['1']['q95']:.2f}] "
                f"hd={agg['head_share']['median']:.3f} dep={agg['dep_rate']['median']:.4f} imm={agg['dep_imm_cross_frac']['median']:.3f}",
                flush=True,
            )
        results["panels"][pn] = p_out
        print(f"  [{pn} Companion G1 done in {time.time()-tp:.1f}s]", flush=True)

    results["elapsed_sec"] = round(time.time() - t0, 1)
    out_path.write_text(json.dumps(results, indent=2))
    print(f"Saved {out_path} ({time.time()-t0:.1f}s)", flush=True)


def run_goal2(panels: list[str], n_ens: int = 39):
    t0 = time.time()
    t90 = float(t_dist.ppf(0.90, df=4))
    g2_ref = json.load(open(BASE / "rival_g2_results.json"))
    out_path = BASE / ("companion_g2_" + "_".join(p.split("_")[0] for p in panels) + ".json" if len(panels) < 3 else "companion_g2_results.json")
    results = {"n_ens": n_ens, "arms": [a[0] for a in NEW_ARMS], "panels": {}}

    for pn in panels:
        tp = time.time()
        cfg = gold.PANELS[pn]
        data, sb = gold.load_cached(pn)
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

        arm_names = ["P4_m3_9sc"] + [a[0] for a in NEW_ARMS]
        per_origin = {an: [] for an in arm_names}
        r5_extinct = []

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

            med_tr = cr._top_k_center(X_tr, R_tr, K)[:, 0]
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

            fits = fit_two_arms(X_tr, R_tr, K, fl_tr, spec_b=sb if cfg["spec_b"] else None)
            sd_o = 9000 + 100 * oi

            # P4 verification
            af_p4 = fits["P4_m3_9sc"]
            filt_p4 = cr.filter_endpoints(X_tr, R_tr, af_p4)
            fc_p4 = gold._forecast_exact_single_pass(filt_p4, af_p4, horizons, n_ens=n_ens, seed=sd_o)
            per_origin["P4_m3_9sc"].append(
                rms.eval_origin_universal(fc_p4, Xr_true, R_true, S_true, S_T0, K, horizons, cohorts, head_idx, hd_eval_idx, n_ens)
            )

            # 2 new arms
            fc_r0l = rms.forecast_r0_rw_raw(fits["R0_rw_lasting"], X_tr, R_tr, horizons, n_ens, sd_o)
            per_origin["R0_rw_lasting"].append(
                rms.eval_origin_universal(fc_r0l, Xr_true, R_true, S_true, S_T0, K, horizons, cohorts, head_idx, hd_eval_idx, n_ens)
            )

            fc_r5p = forecast_r5_neutral_wf_plus_layer(fits["R5_neutral_wf_plus_layer"], X_tr, R_tr, horizons, n_ens, sd_o)
            r5_extinct.append(float(np.mean(fc_r5p[max_h]["exited"][all_K])))
            per_origin["R5_neutral_wf_plus_layer"].append(
                rms.eval_origin_universal(fc_r5p, Xr_true, R_true, S_true, S_T0, K, horizons, cohorts, head_idx, hd_eval_idx, n_ens)
            )

        # Verify P4 matches saved rival_g2_results.json to < 1e-10
        saved_p4 = g2_ref["panels"][pn]["arms"]["P4_m3_9sc"]["by_h"]
        base_orig = per_origin["P4_m3_9sc"]
        for h in horizons:
            hs = str(h)
            v_new = float(np.nanmean([base_orig[oi][hs]["strata"]["all"]["x_crps"] for oi in range(len(origins))]))
            v_old = saved_p4[hs]["strata"]["all"]["x_crps"]
            assert abs(v_new - v_old) < 1e-10, f"P4 mismatch on {pn} h={h}: {v_new} vs {v_old}"

        p_out = {"origins": origins, "horizons": horizons, "r5_plus_extinct_hL": float(np.mean(r5_extinct)), "arms": {}}
        hl = str(horizons[-1])
        print(f"\n=== COMPANION GOAL 2: {pn} (P4 < 1e-10 OK; R5+layer ext@h{hl}={np.mean(r5_extinct):.4f}) ===", flush=True)
        for an, sc, _ in NEW_ARMS:
            a_sum = {"sc": sc, "by_h": {}}
            for h in horizons:
                hs = str(h)
                hs_d = {"strata": {}}
                for sname in ("all", "head_K16", "mid_K16_K2", "outer_K2_K", "vol_low", "vol_mid", "vol_high"):
                    sd_d = {}
                    for mkey in ("x_crps", "lr_crps", "cov90", "med_mae", "width"):
                        vals = np.array([per_origin[an][oi][hs]["strata"][sname][mkey] for oi in range(len(origins))])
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
                hs_d["fbrier_hd"] = float(np.mean([per_origin[an][oi][hs]["fbrier_hd"] for oi in range(len(origins))]))
                hs_d["share_hd_mae_ppm"] = float(np.mean([per_origin[an][oi][hs]["share_hd_mae_ppm"] for oi in range(len(origins))]))
                hs_d["share_hd_corr"] = float(np.mean([per_origin[an][oi][hs]["share_hd_corr"] for oi in range(len(origins))]))
                a_sum["by_h"][hs] = hs_d
            p_out["arms"][an] = a_sum
            s1, s4, sL = a_sum["by_h"]["1"]["strata"], a_sum["by_h"]["4"]["strata"], a_sum["by_h"][hl]["strata"]
            print(
                f"  {an:<26} ({sc} sc) | h1: X={s1['all']['x_crps_rel_pct']:+6.1f}% c90={s1['all']['cov90']:.3f} | "
                f"h4: X={s4['all']['x_crps_rel_pct']:+6.1f}% c90={s4['all']['cov90']:.3f} | "
                f"h{hl}: X={sL['all']['x_crps_rel_pct']:+6.1f}% HD={sL['head_K16']['x_crps_rel_pct']:+6.1f}% (c90_HD={sL['head_K16']['cov90']:.3f}) "
                f"R={sL['all']['lr_crps_rel_pct']:+6.1f}% c90={sL['all']['cov90']:.3f} fBr={a_sum['by_h'][hl]['fbrier_hd']:.4f}",
                flush=True,
            )
        results["panels"][pn] = p_out
        print(f"  [{pn} Companion G2 done in {time.time()-tp:.1f}s]", flush=True)

    results["elapsed_sec"] = round(time.time() - t0, 1)
    out_path.write_text(json.dumps(results, indent=2))
    print(f"Saved {out_path} ({time.time()-t0:.1f}s)", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--mode", choices=["g1", "g2", "all"], default="all")
    ap.add_argument("--panels", nargs="+", default=PANELS)
    args = ap.parse_args()
    if args.self_test:
        run_self_test()
        return
    if args.mode in ("g1", "all"):
        run_goal1(args.panels, n_seeds=20)
    if args.mode in ("g2", "all"):
        run_goal2(args.panels, n_ens=39)


if __name__ == "__main__":
    main()
