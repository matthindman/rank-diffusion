#!/usr/bin/env python3
"""Unified 3-Panel Rival-Model Benchmark Suite (FB Pages, Reddit Comments, Reddit Submissions).

Evaluates 7 fair, platform-calibrated literature rival arms side-by-side with our
9-scalar minimal core (P4_m3_9sc) and 12-scalar Round 6 parent (M0_R6) under ONE
identical Goal 1 (20 paired seeds, exact persistent-ID re-indexing) + Goal 2
(5 prefix-trained rolling origins x M=39, stratified by permanent rank & volatility
tercile) scoring path.

Incorporates pre-run audit fixes from Opus 5.5, Astra 6.2, and Fable 5.2:
- Shared rank-homogeneous observation & absence layer for level-space rivals (R1, R3, R4)
- Exact persistent-ID matrix re-indexing for replacement arms (R5, R6) so dep_rate,
  turnover, boundary_ratio, and gapped_rho have zero slot-reuse artifacts
- R5 neutral copying calibrated to rank-K lasting variance (c_K = 1/sigma_L^2,
  M_eff = c_K / p_K) and incumbent slide mu_slide (no arbitrary cap)
- R6 Iniguez et al. (2022) exact Eqs. 3-4 flux/discovery calibration (4 substeps/wk)
- R4 smooth Brownian Atlas given identical 6-step drift refinement as P4/M0
- Direct M0_R6 + P4_m3_9sc fitting (6x faster than fitting all 12 parsimony arms)

Strictly DEVELOPMENT caches only (facebook_a, reddit_comments_ext, reddit_submissions_long).
Leaves llm_fitting/common_rankdiff.py and all frozen files 100% untouched.
"""
from __future__ import annotations

import json
import math
import sys
import time
from dataclasses import dataclass
from pathlib import Path
import numpy as np
from scipy.optimize import least_squares
from scipy.stats import t as t_dist

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "llm_fitting"))
sys.path.insert(0, str(ROOT / "llm_fitting/runs/2026-11-25_common_model"))
sys.path.insert(0, str(ROOT / "llm_fitting/runs/2026-11-25_common_model/round10_council"))

import common_rankdiff as cr  # noqa: E402
import round3_gold_benchmark as gold  # noqa: E402
import parsimony_fit_helper as pfh  # noqa: E402
import parsimony_ablation_g2 as g2mod  # noqa: E402

OUT_DIR = Path(__file__).resolve().parent
ALLOWED_PANELS = ("facebook_a", "reddit_comments_ext", "reddit_submissions_long")

RIVAL_ARMS = [
    ("M0_R6",            12, "Round 6 parent (12 sc)"),
    ("P4_m3_9sc",         9, "9-scalar minimal core (P4)"),
    ("R0_rw_raw",         1, "Textbook 1-state Gibrat RW (1w SD)"),
    ("R1_gibrat_core",    6, "Fair driftless Gibrat + shared noise/abs"),
    ("R2_ar1_fixedhome",  5, "Stationary fixed-home AR(1)+noise + abs"),
    ("R3_firm_gabaix",    6, "Firm-like Stanley/Gabaix (beta=0.20, floor) + shared"),
    ("R4_atlas_smooth",   6, "Smooth Brownian Atlas (beta=0, no jumps/svol) + shared"),
    ("R5_neutral_wf",     4, "Neutral copying Wright-Fisher (M_eff at K, mu_slide) + abs"),
    ("R6_iniguez_flux",   4, "Iniguez et al. (2022) rank flux (tau, nu) + abs"),
]


# --------------------------------------------------------------------------- #
# Helper: Exact Persistent-ID Matrix Re-indexing for Goal 1 (zero slot artifacts)
# --------------------------------------------------------------------------- #
def _has_id_turnover(ids: np.ndarray | None) -> bool:
    if ids is None:
        return False
    return bool(np.any(ids != ids[0:1, :]))


def reindex_by_persistent_id(
    X: np.ndarray, R: np.ndarray, ids: np.ndarray, K: int
) -> tuple[np.ndarray, np.ndarray]:
    """Convert slot-indexed (T, N) panel with entity IDs into persistent-ID-indexed (T, M_uid)
    matrices so gold.structure_stats computes turnover, dep_rate, imm/ret/term, boundary_ratio,
    and gapped_rho with zero slot-reuse artifacts.

    Retains all IDs that ever appear with rank <= 2*K (or finite X if total unique IDs <= 4*N).
    """
    T, N = X.shape
    valid = (ids >= 0) & np.isfinite(X)
    # Keep all IDs that ever appear in top 2*K (sufficient for K boundary, departures, & blocks)
    # or all valid IDs if compact
    all_ids = np.unique(ids[valid])
    if all_ids.size > 4 * N:
        keep_mask = valid & np.isfinite(R) & (R <= 2 * K)
        kept_ids = np.unique(ids[keep_mask])
    else:
        kept_ids = all_ids
    M = kept_ids.size
    X_id = np.full((T, M), np.nan, dtype=np.float32)
    R_id = np.full((T, M), np.nan, dtype=np.float32)

    # Vectorized scatter per week via searchsorted on sorted kept_ids
    for t in range(T):
        ok = valid[t]
        if not ok.any():
            continue
        id_t = ids[t, ok]
        pos = np.searchsorted(kept_ids, id_t)
        hit = (pos < M) & (kept_ids[np.minimum(pos, M - 1)] == id_t)
        if hit.any():
            cols = pos[hit]
            X_id[t, cols] = X[t, ok][hit]
            R_id[t, cols] = R[t, ok][hit]
    return X_id.astype(float), R_id.astype(float)


def structure_stats_id_aware(
    X: np.ndarray, R: np.ndarray, K: int, cfg: dict, ids: np.ndarray | None = None
) -> dict:
    """Drop-in wrapper around gold.structure_stats with exact persistent-ID re-indexing
    whenever an arm replaces entity IDs inside matrix slots (R5, R6)."""
    frac_clip = float(np.nanmean(X > 40.0)) if np.any(np.isfinite(X)) else 0.0
    if _has_id_turnover(ids):
        X_id, R_id = reindex_by_persistent_id(X, R, ids, K)
        st = gold.structure_stats(X_id, R_id, K, cfg, ids=None)
    else:
        st = gold.structure_stats(X, R, K, cfg, ids=ids)
    st["frac_clipped_40"] = frac_clip
    return st


# --------------------------------------------------------------------------- #
# Helper: Shared observation/absence layer + direct fast M0_R6 / P4_m3_9sc fit
# --------------------------------------------------------------------------- #
@dataclass
class SharedLayer:
    phi: float
    a_xi: float
    a_obs: float
    a_abs: float
    b_abs: float
    spec_b_pinned: bool
    a_obs_floor: float
    b_obs_floor: float
    K: int
    N: int
    L_K: float
    z_K: float
    u_lo: float
    u_hi: float
    ladder_obs: np.ndarray
    S_K: float
    sL2_b: np.ndarray
    band_level: np.ndarray
    w_oct: np.ndarray
    in_k: np.ndarray


def _make_common_from_shared(
    p_base: cr.CommonParams, sh: SharedLayer, sigma_L0: float, beta: float, drift_z, drift_g
) -> cr.CommonParams:
    return cr.replace(
        p_base,
        sigma_L0=sigma_L0,
        beta=beta,
        phi=sh.phi,
        a_xi=sh.a_xi,
        b_xi=0.0,
        a_obs=sh.a_obs,
        b_obs=0.0,
        s_vol=0.0,
        gamma_L=0.0,
        a_abs=sh.a_abs,
        b_abs=sh.b_abs,
        lam_exit=0.0,
        jump_lam=0.0,
        jump_c=0.0,
        innov_mode="gaussian",
        drift_z=drift_z,
        drift_g=drift_g,
    )


def _fit_m0_and_p4_fast(
    X_tr: np.ndarray, R_tr: np.ndarray, K: int, floors_tr: np.ndarray, spec_b: tuple | None
) -> tuple[cr.CommonParams, cr.CommonParams]:
    """Exact M0_R6 and P4_m3_9sc fit (bit-identical to parsimony_fit_helper, 6x faster)."""
    p_meta_unr = cr.estimate_common(
        X_tr, R_tr, K=K, floors=floors_tr, spec_b=spec_b,
        refine_drift=False, innov_mode="empirical", asymmetry=False, scale_moment="meta",
    )
    w_oct, in_k, _ = pfh._band_weights(X_tr, R_tr, K, floors_tr)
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
        assert np.any(np.nan_to_num(gap_band) > 0.0), "Missing gap_band in diag['jumps']"

    # M0_R6: exact 6-step drift refinement
    dz_m0, dg_m0, _ = cr._refine_drift_smooth(p_meta_unr, p_meta_unr.ladder_obs)
    p_m0 = cr.replace(p_meta_unr, drift_z=dz_m0, drift_g=dg_m0)

    # P4_m3_9sc: lam_exit=0, beta=0, shared b_xi=b_obs=b_T, propagated jump_c, refined drift
    ok_L = in_k & np.isfinite(sL2_b) & (sL2_b > 1e-7) & np.isfinite(band_level)
    sigma_L0 = float(math.exp(0.5 * float(np.sum(w_oct[ok_L] * np.log(sL2_b[ok_L])) / max(float(np.sum(w_oct[ok_L])), 1e-12)))) if ok_L.any() else float(p_meta_unr.sigma_L0)

    ok_xi = in_k & np.isfinite(vxi_b) & (vxi_b > 1e-7)
    ok_ob = in_k & np.isfinite(obs_src) & (obs_src > 1e-7)
    a_xi, b_xi = float(p_meta_unr.a_xi), float(p_meta_unr.b_xi)
    a_obs, b_obs = float(p_meta_unr.a_obs), float(p_meta_unr.b_obs)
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
    elif ok_xi.any():
        b_obs = b_xi

    jump_lam, jump_c = float(p_meta_unr.jump_lam), float(p_meta_unr.jump_c)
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

    dz_p4, dg_p4 = cr._closed_form_atlas_drift(
        sigma_L0, 0.0, L_K, float(p_meta_unr.u_lo), float(p_meta_unr.u_hi),
        p_meta_unr.ladder_obs, p_meta_unr.N, jump_var_fn=jump_var_fn,
    )
    p_p4_unr = cr.replace(
        p_meta_unr, sigma_L0=sigma_L0, beta=0.0, a_xi=a_xi, b_xi=b_xi,
        a_obs=a_obs, b_obs=b_obs, jump_lam=jump_lam, jump_c=jump_c, lam_exit=0.0,
        drift_z=dz_p4, drift_g=dg_p4,
    )
    dz_p4r, dg_p4r, _ = cr._refine_drift_smooth(p_p4_unr, p_p4_unr.ladder_obs)
    p_p4 = cr.replace(p_p4_unr, drift_z=dz_p4r, drift_g=dg_p4r)
    return p_m0, p_p4


def _apply_absence_mask(
    X: np.ndarray, R_lat: np.ndarray, a_abs: float, b_abs: float, z_K: float, N: int, rng: np.random.Generator
) -> tuple[np.ndarray, np.ndarray]:
    z = np.log(np.clip((R_lat - 0.5) / N, cr.Z_CLIP, 1.0))
    p_abs = cr._sigmoid(a_abs + b_abs * np.clip(z - z_K, -8.0, 2.0))
    miss = rng.random(X.shape) < p_abs
    Xo = np.where(miss, np.nan, X)
    Ro = np.full_like(Xo, np.nan)
    for t in range(Xo.shape[0]):
        ok = np.flatnonzero(np.isfinite(Xo[t]))
        if ok.size:
            o = ok[np.argsort(-Xo[t, ok], kind="stable")]
            Ro[t, o] = np.arange(1, o.size + 1, dtype=float)
    return Xo, Ro


def _ranks_from_X(X: np.ndarray) -> np.ndarray:
    R = np.full_like(X, np.nan)
    for t in range(X.shape[0]):
        ok = np.flatnonzero(np.isfinite(X[t]))
        if ok.size:
            o = ok[np.argsort(-X[t, ok], kind="stable")]
            R[t, o] = np.arange(1, o.size + 1, dtype=float)
    return R


# --------------------------------------------------------------------------- #
# Calibrators for all 9 arms (strictly from training prefix X_tr, R_tr)
# --------------------------------------------------------------------------- #
def fit_r5_neutral_wf(
    X_tr: np.ndarray, R_tr: np.ndarray, floors_tr: np.ndarray, K: int, sigma_L_const: float, ladder_obs: np.ndarray
) -> dict:
    """Wright-Fisher neutral copying calibrator (Opus + Fable rank-K lasting variance fix):
      c_K = 1 / sigma_L^2  =>  M_eff = c_K / p_K  (no arbitrary cap!)
      mu  = mu_slide       (incumbent weekly fractional share decline, not boundary crossings)
    Also logs diagnostic M_eff_1w (1-week raw share variance) to document why short-run calibration
    cannot sustain the list.
    """
    T, N = X_tr.shape
    pen = np.where(np.isfinite(R_tr), R_tr, floors_tr[:, None])
    pr = np.mean(pen, axis=0)
    pr_ord = np.empty(N, dtype=int)
    pr_ord[np.argsort(pr, kind="stable")] = np.arange(1, N + 1)
    top_k = np.flatnonzero(pr_ord <= K)

    A = np.where(np.isfinite(X_tr), np.expm1(np.clip(X_tr, 0.0, 40.0)), 0.0)
    tot = np.maximum(np.sum(A, axis=1), 1.0)
    P = A / tot[:, None]
    total_vol_med = float(np.median(tot))

    # Weekly incumbent slide mu_slide: E[p_t | p_{t-1}] = (1 - mu) * p_{t-1}
    obs = np.isfinite(X_tr[:, top_k])
    both = obs[1:] & obs[:-1]
    p_prev = P[:-1, top_k]
    p_curr = P[1:, top_k]
    num_mu = float(np.sum(np.where(both, p_curr, 0.0)))
    den_mu = float(np.sum(np.where(both, p_prev, 0.0)))
    mu_slide = float(np.clip(1.0 - num_mu / max(den_mu, 1e-12), 1e-4, 0.15))

    # Rank-K share p_K from observed training ladder
    a_lad = np.expm1(np.clip(ladder_obs, 0.0, 40.0))
    p_lad = a_lad / max(float(np.sum(a_lad)), 1.0)
    p_K = max(float(p_lad[min(K - 1, N - 1)]), 1e-12)

    # Exact Wright-Fisher lasting-variance calibration at rank K: Var(d log c) ~ 1 / c_K = sigma_L^2
    c_K = 1.0 / max(sigma_L_const ** 2, 1e-4)
    M_eff = int(max(round(c_K / p_K), 4 * K))

    # Diagnostic 1-week share-variance implied M_eff (kept for reporting only)
    q = (1.0 - mu_slide) * p_prev
    M_eff_1w = int(round(float(np.sum(np.where(both, q * (1.0 - q), 0.0))) / max(float(np.sum(np.where(both, (p_curr - q) ** 2, 0.0))), 1e-15)))

    return dict(M_eff=M_eff, M_eff_1w=M_eff_1w, c_K=c_K, p_K=p_K, mu=mu_slide, total_vol_med=total_vol_med)


def fit_r6_iniguez_flux(X_tr: np.ndarray, R_tr: np.ndarray, K: int, N: int) -> dict:
    """Calibrate Iniguez et al. (2022) Eqs. 3-4 (tau, nu) from weekly top-K flux F and discovery rate o_dot."""
    T = R_tr.shape[0]
    p = float(K) / float(N)
    in_k = np.isfinite(R_tr) & (R_tr <= K)
    flux_vals = []
    for t in range(1, T):
        a_prev = in_k[t - 1]
        a_curr = in_k[t]
        denom = max(int(a_curr.sum()), 1)
        flux_vals.append(1.0 - float(np.sum(a_prev & a_curr)) / denom)
    F_obs = float(np.clip(np.mean(flux_vals), 1e-4, 0.95))

    ever_k = int(np.sum(np.any(in_k, axis=0)))
    o_dot_obs = float(max((ever_k / float(K) - 1.0) / max(T - 1, 1), 1e-5))

    def resid(u):
        tau, nu = float(u[0]), float(u[1])
        F_mod = 1.0 - math.exp(-nu) * (p + (1.0 - p) * math.exp(-tau))
        od_mod = (nu * (nu + tau)) / max(nu + p * tau, 1e-12)
        return np.array([(F_mod - F_obs) / max(F_obs, 1e-4), (od_mod - o_dot_obs) / max(o_dot_obs, 1e-4)])

    res = least_squares(resid, x0=[max(F_obs, 0.02), min(o_dot_obs, 0.02)], bounds=([0.0, 0.0], [5.0, 2.0]))
    tau_hat, nu_hat = float(res.x[0]), float(res.x[1])
    F_fit = 1.0 - math.exp(-nu_hat) * (p + (1.0 - p) * math.exp(-tau_hat))
    od_fit = (nu_hat * (nu_hat + tau_hat)) / max(nu_hat + p * tau_hat, 1e-12)
    return dict(tau=tau_hat, nu=nu_hat, p=p, F_obs=F_obs, o_dot_obs=o_dot_obs, F_fit=F_fit, od_fit=od_fit)


def fit_r2_ar1_fixedhome(X_tr: np.ndarray, R_tr: np.ndarray, floors_tr: np.ndarray, K: int, sh: SharedLayer) -> dict:
    """Fit stationary AR(1) + white observation noise (zero lasting diffusion) from pooled variogram."""
    T, N = X_tr.shape
    med_tr = cr._top_k_center(X_tr, R_tr, K)[:, 0]
    Xc = X_tr - med_tr[:, None]
    pen = np.where(np.isfinite(R_tr), R_tr, floors_tr[:, None])
    pr = np.mean(pen, axis=0)
    pr_ord = np.empty(N, dtype=int)
    pr_ord[np.argsort(pr, kind="stable")] = np.arange(1, N + 1)
    top_k = np.flatnonzero(pr_ord <= K)
    Xsub = Xc[:, top_k]

    H_max = min(26, max(6, T // 3))
    hs = np.arange(1, H_max + 1, dtype=float)
    D = np.empty(H_max, float)
    for i, h in enumerate(range(1, H_max + 1)):
        d = Xsub[h:] - Xsub[:-h]
        with np.errstate(all="ignore"):
            D[i] = float(np.nanmean(d * d))

    rho_grid = np.concatenate([np.linspace(0.05, 0.90, 18), np.linspace(0.91, 0.99, 17)])
    best_sse = float("inf")
    best = (0.85, 0.25, 0.05)
    for rho in rho_grid:
        A_mat = np.column_stack([2.0 * np.ones(H_max), 2.0 * (1.0 - rho ** hs)])
        coef, _ = cr.nnls(A_mat, D)
        sse = float(np.sum((A_mat @ coef - D) ** 2))
        if sse < best_sse:
            best_sse = sse
            best = (float(rho), float(coef[1]), float(coef[0]))

    rho_hat, V_xi_hat, so2_hat = best
    V_xi_hat = max(V_xi_hat, 1e-4)
    so2_hat = max(so2_hat, 1e-6)

    # Empirical-Bayes shrunk entity homes mu_i (using exact pooled between-entity variance, no arbitrary 0.05 floor)
    edges = cr._band_edges(K, N)
    nb = len(edges) - 1
    band_all = np.clip(np.searchsorted(edges, pr_ord, side="right") - 1, 0, nb - 1)
    with np.errstate(all="ignore"):
        raw_mean = np.nanmean(Xc, axis=0)
    n_obs = np.sum(np.isfinite(Xc), axis=0).astype(float)
    # Exact finite-T variance of sample mean of AR(1) + white noise (more accurate than asymptotic (1+rho)/(1-rho)!)
    # Var(mean(xi_1..n)) = (V_xi / n) * (1 + 2*rho/(1-rho) - 2*rho*(1-rho^n)/(n*(1-rho)^2))
    omr = max(1.0 - rho_hat, 1e-3)
    n_safe = np.maximum(n_obs, 1.0)
    ar_fac = 1.0 + (2.0 * rho_hat / omr) * (1.0 - (1.0 - rho_hat ** n_safe) / (n_safe * omr))
    samp_var = (so2_hat + V_xi_hat * np.maximum(ar_fac, 1.0)) / n_safe

    # Prior variance across entities within permanent-rank band (use true empirical excess variance, min 0.10)
    mu_eb = np.zeros(N, float)
    post_var_mu = np.zeros(N, float)
    for b in range(nb):
        idx = np.flatnonzero(band_all == b)
        ok = idx[np.isfinite(raw_mean[idx]) & (n_obs[idx] >= 2)]
        b_mean = float(np.median(raw_mean[ok])) if ok.size else float(sh.ladder_obs[min(int(edges[b]), N - 1)] - sh.L_K)
        b_var = max(float(np.var(raw_mean[ok])) - float(np.median(samp_var[ok])), 0.15) if ok.size >= 5 else 0.5
        for j in idx:
            if np.isfinite(raw_mean[j]) and n_obs[j] >= 1:
                w = b_var / (b_var + samp_var[j])
                mu_eb[j] = w * raw_mean[j] + (1.0 - w) * b_mean
                post_var_mu[j] = w * samp_var[j]
            else:
                mu_eb[j] = b_mean
                post_var_mu[j] = b_var
    return dict(rho=rho_hat, V_xi=V_xi_hat, so2=so2_hat, mu_eb=mu_eb, post_var_mu=post_var_mu,
                a_abs=sh.a_abs, b_abs=sh.b_abs, z_K=sh.z_K, K=K, N=N)


def fit_all_rivals(
    X_tr: np.ndarray, R_tr: np.ndarray, K: int, floors_tr: np.ndarray, spec_b: tuple | None = None
) -> dict:
    """Fit M0_R6, P4_m3_9sc, and all 7 classic rival arms strictly from (X_tr, R_tr)."""
    T, N = X_tr.shape
    p_m0, p_p4 = _fit_m0_and_p4_fast(X_tr, R_tr, K, floors_tr, spec_b)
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

    sh = SharedLayer(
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

    # R0_rw_raw: 1-week centered increment SD on permanent top-K
    med_tr = cr._top_k_center(X_tr, R_tr, K)[:, 0]
    Xc = X_tr - med_tr[:, None]
    pen = np.where(np.isfinite(R_tr), R_tr, floors_tr[:, None])
    pr = np.mean(pen, axis=0)
    pr_ord = np.empty(N, dtype=int)
    pr_ord[np.argsort(pr, kind="stable")] = np.arange(1, N + 1)
    top_k = np.flatnonzero(pr_ord <= K)
    d1 = Xc[1:, top_k] - Xc[:-1, top_k]
    with np.errstate(all="ignore"):
        sigma_rw_1w = float(np.sqrt(np.nanmean(d1 * d1)))

    # R1_gibrat_core: driftless constant lasting RW + shared layer
    z_zero = np.array([-14.0, 0.0])
    g_zero = np.array([0.0, 0.0])
    p_r1 = _make_common_from_shared(p_var_unr, sh, sigma_L_const, 0.0, z_zero, g_zero)

    # R2_ar1_fixedhome: stationary AR(1) + white noise + absence
    r2_fit = fit_r2_ar1_fixedhome(X_tr, R_tr, floors_tr, K, sh)

    # R3_firm_gabaix: beta = 0.20 refitted sigma_L0 + local drift g_bar = sigma_L0^2 / (2 S_K) + reflected floor + shared layer
    beta_firm = 0.20
    if ok_L.any():
        u_b = np.clip(band_level[ok_L] - sh.L_K, sh.u_lo, sh.u_hi)
        c0_f = float(np.sum(w_oct[ok_L] * (np.log(sL2_b[ok_L]) + 2.0 * beta_firm * u_b)) / max(float(np.sum(w_oct[ok_L])), 1e-12))
        sigma_L0_firm = float(math.exp(0.5 * c0_f))
    else:
        sigma_L0_firm = sigma_L_const
    g_bar_firm = (sigma_L0_firm ** 2) / (2.0 * sh.S_K)
    p_r3 = _make_common_from_shared(p_var_unr, sh, sigma_L0_firm, beta_firm, z_zero, np.array([-g_bar_firm, -g_bar_firm]))
    r3_pack = dict(params=p_r3, g_bar=g_bar_firm, floor=float(np.min(lad)))

    # R4_atlas_smooth: smooth constant Brownian Atlas drift WITH identical 6-step drift refinement + shared layer
    dz_a, dg_a = cr._closed_form_atlas_drift(sigma_L_const, 0.0, sh.L_K, sh.u_lo, sh.u_hi, lad, N, jump_var_fn=None)
    p_r4_unr = _make_common_from_shared(p_var_unr, sh, sigma_L_const, 0.0, dz_a, dg_a)
    dz_ar, dg_ar, _ = cr._refine_drift_smooth(p_r4_unr, lad)
    p_r4 = cr.replace(p_r4_unr, drift_z=dz_ar, drift_g=dg_ar)

    # R5_neutral_wf & R6_iniguez_flux
    r5_fit = fit_r5_neutral_wf(X_tr, R_tr, floors_tr, K, sigma_L_const, lad)
    r5_fit.update(a_abs=sh.a_abs, b_abs=sh.b_abs, z_K=sh.z_K, K=K, N=N)

    r6_fit = fit_r6_iniguez_flux(X_tr, R_tr, K, N)
    r6_fit.update(a_abs=sh.a_abs, b_abs=sh.b_abs, z_K=sh.z_K, K=K, N=N, ladder_obs=lad)

    return dict(
        M0_R6=p_m0,
        P4_m3_9sc=p_p4,
        R0_rw_raw=dict(sigma_1w=sigma_rw_1w, K=K, N=N),
        R1_gibrat_core=p_r1,
        R2_ar1_fixedhome=r2_fit,
        R3_firm_gabaix=r3_pack,
        R4_atlas_smooth=p_r4,
        R5_neutral_wf=r5_fit,
        R6_iniguez_flux=r6_fit,
    )


# --------------------------------------------------------------------------- #
# Goal 1 Simulators (all return X_sim (T, N), R_sim (T, N), ids_sim (T, N))
# --------------------------------------------------------------------------- #
def sim_r0_rw_raw(fit: dict, L0: np.ndarray, T: int, seed: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    rng = np.random.default_rng(seed)
    N = L0.size
    steps = fit["sigma_1w"] * rng.standard_normal((T, N))
    steps[0] = 0.0
    X = L0[None, :] + np.cumsum(steps, axis=0)
    R = _ranks_from_X(X)
    ids = np.broadcast_to(np.arange(N, dtype=np.int64)[None, :], (T, N)).copy()
    return X, R, ids


def sim_r2_ar1_fixedhome(fit: dict, L0: np.ndarray, T: int, seed: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    rng = np.random.default_rng(seed)
    N = L0.size
    rho = fit["rho"]
    v_xi = fit["V_xi"]
    so = math.sqrt(fit["so2"])
    sd_innov = math.sqrt(v_xi * max(1.0 - rho * rho, 0.0))
    xi = math.sqrt(v_xi) * rng.standard_normal(N)
    X_lat = np.empty((T, N), float)
    for t in range(T):
        if t > 0:
            xi = rho * xi + sd_innov * rng.standard_normal(N)
        X_lat[t] = L0 + xi + so * rng.standard_normal(N)
    R_lat = _ranks_from_X(np.broadcast_to(L0[None, :], (T, N)))
    Xo, Ro = _apply_absence_mask(X_lat, R_lat, fit["a_abs"], fit["b_abs"], fit["z_K"], N, rng)
    ids = np.broadcast_to(np.arange(N, dtype=np.int64)[None, :], (T, N)).copy()
    return Xo, Ro, ids


def sim_r3_firm_gabaix(pack: dict, L0: np.ndarray, T: int, seed: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    rng = np.random.default_rng(seed)
    p: cr.CommonParams = pack["params"]
    g_bar = float(pack["g_bar"])
    floor = float(pack["floor"])
    N = L0.size
    L = L0.copy()
    xi = math.sqrt(cr.v_xi_of(p, np.zeros(N))[0]) * rng.standard_normal(N)
    sd_xi_in = math.sqrt(cr.v_xi_of(p, np.zeros(N))[0] * max(1.0 - p.phi * p.phi, 0.0))
    X = np.empty((T, N), float)
    R_lat = np.empty((T, N), float)
    for t in range(T):
        if t > 0:
            for _ in range(2):
                sL = cr.sigma_L_of(p, L)
                L_prop = L - 0.5 * g_bar + sL * math.sqrt(0.5) * rng.standard_normal(N)
                L = np.where(L_prop < floor, floor + (floor - L_prop), L_prop)
            xi = p.phi * xi + sd_xi_in * rng.standard_normal(N)
        ord_L = np.argsort(-L, kind="stable")
        rk = np.empty(N, float)
        rk[ord_L] = np.arange(1, N + 1, dtype=float)
        R_lat[t] = rk
        z = np.log(np.clip((rk - 0.5) / N, cr.Z_CLIP, 1.0))
        so = cr.sigma_obs_of(p, z)
        X[t] = L + xi + so * rng.standard_normal(N)
    Xo, Ro = _apply_absence_mask(X, R_lat, p.a_abs, p.b_abs, p.z_K, N, rng)
    ids = np.broadcast_to(np.arange(N, dtype=np.int64)[None, :], (T, N)).copy()
    return Xo, Ro, ids


def _safe_multinomial(rng: np.random.Generator, n: int, p: np.ndarray) -> np.ndarray:
    """Float64-safe multinomial draw avoiding sum(p[:-1]) > 1.0 rounding errors for large N."""
    if n <= 0 or p.size == 0:
        return np.zeros(p.size, dtype=np.int64)
    p64 = np.maximum(np.asarray(p, dtype=np.float64), 0.0)
    s = float(np.sum(p64))
    if s <= 0.0:
        return np.zeros(p.size, dtype=np.int64)
    p64 = p64 / s
    # Guarantee sum(p64[:-1]) <= 1.0 strictly in IEEE-754 float64
    s_head = float(np.sum(p64[:-1]))
    if s_head >= 1.0:
        p64[:-1] *= (1.0 - 1e-12) / s_head
        s_head = float(np.sum(p64[:-1]))
    p64[-1] = max(1.0 - s_head, 0.0)
    return rng.multinomial(int(n), p64).astype(np.int64)


def sim_r5_neutral_wf(fit: dict, L0: np.ndarray, T: int, seed: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Mass-conserving Wright-Fisher neutral copying + panel absence (handles large M_eff cleanly)."""
    rng = np.random.default_rng(seed)
    M = int(fit["M_eff"])
    mu = float(fit["mu"])
    tot_vol = float(fit["total_vol_med"])
    N = int(fit["N"])

    a0 = np.expm1(np.clip(L0, 0.0, 40.0))
    p0 = a0 / max(float(np.sum(a0)), 1.0)
    counts = _safe_multinomial(rng, M, p0)
    active_ids = np.arange(N, dtype=np.int64)
    keep = counts > 0
    counts, active_ids = counts[keep], active_ids[keep]
    next_id = N
    # Track total mass of untracked count-1 singletons separately so incumbent shares shrink by exact (1-mu)
    untracked_mass = 0

    X_out = np.full((T, N), np.nan, float)
    R_lat = np.full((T, N), float(N), float)
    ids_out = np.full((T, N), -1, np.int64)

    for t in range(T):
        if t > 0:
            n_new = int(rng.binomial(M, mu))
            m_copy = M - n_new
            # Draw copied tokens across tracked IDs + untracked singleton pool
            tot_c = int(np.sum(counts)) + untracked_mass
            if untracked_mass > 0:
                p_tracked = float(np.sum(counts)) / float(tot_c)
                m_tracked = int(rng.binomial(m_copy, p_tracked))
                untracked_mass = m_copy - m_tracked
            else:
                m_tracked = m_copy
            p_cur = counts / max(float(np.sum(counts)), 1.0)
            new_c = _safe_multinomial(rng, m_tracked, p_cur)
            keep = new_c > 0
            c_keep, id_keep = new_c[keep], active_ids[keep]
            # Track up to max(0, 2*N - c_keep.size) fresh singletons; fold overflow singletons into untracked_mass
            room = max(2 * N - c_keep.size, 0)
            n_track = min(n_new, room)
            untracked_mass += (n_new - n_track)
            if n_track > 0:
                counts = np.concatenate([c_keep, np.ones(n_track, dtype=np.int64)])
                active_ids = np.concatenate([id_keep, np.arange(next_id, next_id + n_track, dtype=np.int64)])
                next_id += n_track
            else:
                counts, active_ids = c_keep, id_keep
            if counts.size > 2 * N:
                top_keep = np.argpartition(-counts, 2 * N - 1)[:2 * N]
                untracked_mass += int(np.sum(counts) - np.sum(counts[top_keep]))
                counts, active_ids = counts[top_keep], active_ids[top_keep]

        k_rec = min(N, counts.size)
        ord_c = np.argsort(-counts, kind="stable")[:k_rec]
        c_rec, id_rec = counts[ord_c], active_ids[ord_c]
        shares = c_rec / float(M)
        X_out[t, :k_rec] = np.log1p(tot_vol * shares)
        R_lat[t, :k_rec] = np.arange(1, k_rec + 1, dtype=float)
        ids_out[t, :k_rec] = id_rec

    Xo, Ro = _apply_absence_mask(X_out, R_lat, fit["a_abs"], fit["b_abs"], fit["z_K"], N, rng)
    return Xo, Ro, ids_out


def sim_r6_iniguez_flux(fit: dict, T: int, seed: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Exact continuous-time Poisson realization (4 substeps/wk) of Iniguez et al. (2022) Eqs. 3-4."""
    rng = np.random.default_rng(seed)
    N = int(fit["N"])
    tau = float(fit["tau"])
    nu = float(fit["nu"])
    lad = np.asarray(fit["ladder_obs"], float)
    n_sub = 4
    p_rep = 1.0 - math.exp(-nu / n_sub)
    p_disp = 1.0 - math.exp(-tau / n_sub)

    slot_ids = np.arange(N, dtype=np.int64)
    next_id = N
    X_out = np.empty((T, N), float)
    R_lat = np.broadcast_to(np.arange(1, N + 1, dtype=float)[None, :], (T, N)).copy()
    ids_out = np.empty((T, N), np.int64)

    for t in range(T):
        if t > 0:
            for _ in range(n_sub):
                rep = rng.random(N) < p_rep
                nr = int(rep.sum())
                if nr:
                    slot_ids[rep] = np.arange(next_id, next_id + nr, dtype=np.int64)
                    next_id += nr
                disp = rng.random(N) < p_disp
                nd = int(disp.sum())
                if nd:
                    u = (np.arange(N, dtype=float) + 0.5) / N
                    u[disp] = rng.random(nd)
                    slot_ids = slot_ids[np.argsort(u, kind="mergesort")]
        X_out[t] = lad
        ids_out[t] = slot_ids

    Xo, Ro = _apply_absence_mask(X_out, R_lat, fit["a_abs"], fit["b_abs"], fit["z_K"], N, rng)
    return Xo, Ro, ids_out


# --------------------------------------------------------------------------- #
# Goal 2 Forecasters (all return exact gold._forecast_exact_single_pass format)
# --------------------------------------------------------------------------- #
def _pack_forecast_dict(X_ens_by_h, R_ens_by_h, S_ens_by_h, exited_by_h, horizons):
    return {
        h: dict(X_cond=X_ens_by_h[h], R=R_ens_by_h[h], S=S_ens_by_h[h], exited=exited_by_h[h])
        for h in horizons
    }


def forecast_r0_rw_raw(fit: dict, X_tr: np.ndarray, R_tr: np.ndarray, horizons: list[int], n_ens: int, seed: int) -> dict:
    rng = np.random.default_rng(seed)
    T0, N = X_tr.shape
    K = int(fit["K"])
    sig = float(fit["sigma_1w"])
    med_tr = cr._top_k_center(X_tr, R_tr, K)[:, 0]  # 1D shape (T0,)!
    Xc_last = X_tr[-1] - float(med_tr[-1])
    with np.errstate(all="ignore"):
        last_seen = np.nanmean(X_tr - med_tr[:, None], axis=0)
    fill_min = float(np.nanmin(Xc_last)) if np.any(np.isfinite(Xc_last)) else -4.0
    x0 = np.where(np.isfinite(Xc_last), Xc_last, np.where(np.isfinite(last_seen), last_seen, fill_min))
    max_h = max(horizons)
    h_set = set(horizons)
    Xc_out = {h: np.empty((N, n_ens), float) for h in horizons}
    R_out = {h: np.empty((N, n_ens), float) for h in horizons}
    S_out = {h: np.empty((N, n_ens), float) for h in horizons}
    Ex_out = {h: np.zeros((N, n_ens), bool) for h in horizons}
    med_T0 = float(med_tr[-1])

    for m in range(n_ens):
        x = x0.copy()
        for h in range(1, max_h + 1):
            x = x + sig * rng.standard_normal(N)
            if h in h_set:
                o = np.argsort(-x, kind="stable")
                rk = np.empty(N, float)
                rk[o] = np.arange(1, N + 1, dtype=float)
                med_sim = float(np.median(x[o[:K]]))
                Xc_out[h][:, m] = x - med_sim
                R_out[h][:, m] = rk
                A = np.expm1(np.clip(x + med_T0, 0.0, 40.0))
                S_out[h][:, m] = A / max(float(np.sum(A[o[:K]])), 1.0)
    return _pack_forecast_dict(Xc_out, R_out, S_out, Ex_out, horizons)


def forecast_r2_ar1_fixedhome(fit: dict, X_tr: np.ndarray, R_tr: np.ndarray, horizons: list[int], n_ens: int, seed: int) -> dict:
    rng = np.random.default_rng(seed)
    T0, N = X_tr.shape
    K = int(fit["K"])
    rho = float(fit["rho"])
    V_xi = float(fit["V_xi"])
    so2 = float(fit["so2"])
    so = math.sqrt(so2)
    sd_in = math.sqrt(V_xi * max(1.0 - rho * rho, 0.0))
    mu_eb = fit["mu_eb"]
    sd_mu = np.sqrt(np.maximum(fit["post_var_mu"], 0.0))

    med_tr = cr._top_k_center(X_tr, R_tr, K)[:, 0]  # 1D shape (T0,)!
    Xc = X_tr - med_tr[:, None]
    # Exact joint 2-state Kalman filter for [mu_i (constant), xi_it (AR1)] so home & deviation share exact covariance!
    # Prior at t=0: mu ~ N(mu_eb, post_var_mu) already incorporates history OR run exact joint filter from band prior!
    # Simpler & exact: run 1-state filter for xi given mu_eb AND draw (mu_m, xi_m) with exact anti-correlation when observed at T0-1!
    xi_hat = np.zeros(N, float)
    P_xi = np.full(N, V_xi, float)
    q_xi = V_xi * max(1.0 - rho * rho, 0.0)
    for t in range(T0):
        xi_hat = rho * xi_hat
        P_xi = rho * rho * P_xi + q_xi
        obs = np.isfinite(Xc[t])
        if obs.any():
            innov = (Xc[t, obs] - mu_eb[obs]) - xi_hat[obs]
            S_k = P_xi[obs] + so2
            Kg = P_xi[obs] / S_k
            xi_hat[obs] += Kg * innov
            P_xi[obs] *= (1.0 - Kg)

    max_h = max(horizons)
    h_set = set(horizons)
    Xc_out = {h: np.empty((N, n_ens), float) for h in horizons}
    R_out = {h: np.empty((N, n_ens), float) for h in horizons}
    S_out = {h: np.empty((N, n_ens), float) for h in horizons}
    Ex_out = {h: np.zeros((N, n_ens), bool) for h in horizons}
    med_T0 = float(med_tr[-1])
    obs_last = np.isfinite(Xc[-1])

    for m in range(n_ens):
        d_mu = sd_mu * rng.standard_normal(N)
        mu_m = mu_eb + d_mu
        # If observed at T0-1, shifting mu_m up by d_mu shifts the implied residual xi_T0 down by d_mu (preserves X_{T0-1}!)
        xi_m = xi_hat - np.where(obs_last, d_mu, 0.0) + np.sqrt(np.maximum(P_xi, 0.0)) * rng.standard_normal(N)
        ord_mu = np.argsort(-mu_m, kind="stable")
        rk_mu = np.empty(N, float)
        rk_mu[ord_mu] = np.arange(1, N + 1, dtype=float)
        z_mu = np.log(np.clip((rk_mu - 0.5) / N, cr.Z_CLIP, 1.0))
        p_abs = cr._sigmoid(fit["a_abs"] + fit["b_abs"] * np.clip(z_mu - fit["z_K"], -8.0, 2.0))

        for h in range(1, max_h + 1):
            xi_m = rho * xi_m + sd_in * rng.standard_normal(N)
            if h in h_set:
                x_cond = mu_m + xi_m + so * rng.standard_normal(N)
                miss = rng.random(N) < p_abs
                x_obs = np.where(miss, np.nan, x_cond)
                ok = np.flatnonzero(np.isfinite(x_obs))
                o = ok[np.argsort(-x_obs[ok], kind="stable")]
                rk = np.full(N, np.nan, float)
                rk[o] = np.arange(1, o.size + 1, dtype=float)
                med_sim = float(np.median(x_obs[o[:min(K, o.size)]]))
                Xc_out[h][:, m] = x_cond - med_sim
                R_out[h][:, m] = rk
                A = np.where(np.isfinite(x_obs), np.expm1(np.clip(x_obs + med_T0, 0.0, 40.0)), 0.0)
                S_out[h][:, m] = A / max(float(np.sum(A[o[:min(K, o.size)]])), 1.0)
    return _pack_forecast_dict(Xc_out, R_out, S_out, Ex_out, horizons)


def forecast_r3_firm_gabaix(pack: dict, X_tr: np.ndarray, R_tr: np.ndarray, horizons: list[int], n_ens: int, seed: int) -> dict:
    """2-state Kalman init (using exact P11, P12, P22; L_hat already includes last_pmean) + reflected-floor firm-like rollout."""
    rng = np.random.default_rng(seed)
    p: cr.CommonParams = pack["params"]
    g_bar = float(pack["g_bar"])
    floor = float(pack["floor"])
    filt = cr.filter_endpoints(X_tr, R_tr, p)
    N = p.N
    K = p.K
    max_h = max(horizons)
    h_set = set(horizons)

    Xc_out = {h: np.empty((N, n_ens), float) for h in horizons}
    R_out = {h: np.empty((N, n_ens), float) for h in horizons}
    S_out = {h: np.empty((N, n_ens), float) for h in horizons}
    Ex_out = {h: np.zeros((N, n_ens), bool) for h in horizons}

    sd_xi_in = math.sqrt(cr.v_xi_of(p, np.zeros(N))[0] * max(1.0 - p.phi * p.phi, 0.0))
    P11, P12, P22 = filt["P11"], filt["P12"], filt["P22"]
    c00 = np.sqrt(np.maximum(P11, 1e-12))
    c10 = P12 / c00
    c11 = np.sqrt(np.maximum(P22 - c10 * c10, 1e-12))

    for m in range(n_ens):
        z0 = rng.standard_normal(N)
        z1 = rng.standard_normal(N)
        L = filt["L_hat"] + c00 * z0
        xi = filt["xi_hat"] + c10 * z0 + c11 * z1
        for h in range(1, max_h + 1):
            for _ in range(2):
                sL = cr.sigma_L_of(p, L)
                L_prop = L - 0.5 * g_bar + sL * math.sqrt(0.5) * rng.standard_normal(N)
                L = np.where(L_prop < floor, floor + (floor - L_prop), L_prop)
            xi = p.phi * xi + sd_xi_in * rng.standard_normal(N)
            if h in h_set:
                ord_L = np.argsort(-L, kind="stable")
                rk_L = np.empty(N, float)
                rk_L[ord_L] = np.arange(1, N + 1, dtype=float)
                z = np.log(np.clip((rk_L - 0.5) / N, cr.Z_CLIP, 1.0))
                x_cond = L + xi + cr.sigma_obs_of(p, z) * rng.standard_normal(N)
                miss = rng.random(N) < cr.p_abs_of(p, z)
                x_obs = np.where(miss, np.nan, x_cond)
                ok = np.flatnonzero(np.isfinite(x_obs))
                o = ok[np.argsort(-x_obs[ok], kind="stable")]
                rk = np.full(N, np.nan, float)
                rk[o] = np.arange(1, o.size + 1, dtype=float)
                med_sim = float(np.median(x_obs[o[:min(K, o.size)]]))
                Xc_out[h][:, m] = x_cond - med_sim
                R_out[h][:, m] = rk
                A = np.where(np.isfinite(x_obs), np.expm1(np.clip(x_obs, 0.0, 40.0)), 0.0)
                S_out[h][:, m] = A / max(float(np.sum(A[o[:min(K, o.size)]])), 1.0)
    return _pack_forecast_dict(Xc_out, R_out, S_out, Ex_out, horizons)


def forecast_r5_neutral_wf(fit: dict, X_tr: np.ndarray, R_tr: np.ndarray, horizons: list[int], n_ens: int, seed: int) -> dict:
    rng = np.random.default_rng(seed)
    N = int(fit["N"])
    K = int(fit["K"])
    M = int(fit["M_eff"])
    mu = float(fit["mu"])
    tot_vol = float(fit["total_vol_med"])

    A_last = np.where(np.isfinite(X_tr[-1]), np.expm1(np.clip(X_tr[-1], 0.0, 40.0)), np.nan)
    with np.errstate(all="ignore"):
        A_mean = np.nanmean(np.where(np.isfinite(X_tr), np.expm1(np.clip(X_tr, 0.0, 40.0)), np.nan), axis=0)
    A0 = np.where(np.isfinite(A_last), A_last, np.where(np.isfinite(A_mean), A_mean, 1.0))
    p0 = A0 / max(float(np.sum(A0)), 1.0)

    max_h = max(horizons)
    h_set = set(horizons)
    Xc_out = {h: np.empty((N, n_ens), float) for h in horizons}
    R_out = {h: np.full((N, n_ens), np.nan, float) for h in horizons}
    S_out = {h: np.zeros((N, n_ens), float) for h in horizons}
    Ex_out = {h: np.zeros((N, n_ens), bool) for h in horizons}

    for m in range(n_ens):
        counts = _safe_multinomial(rng, M, p0)
        ids = np.arange(N, dtype=np.int64)
        keep = counts > 0
        counts, ids = counts[keep], ids[keep]
        nxt = N
        untracked_mass = 0

        for h in range(1, max_h + 1):
            n_new = int(rng.binomial(M, mu))
            m_copy = M - n_new
            tot_c = int(np.sum(counts)) + untracked_mass
            if untracked_mass > 0:
                p_tracked = float(np.sum(counts)) / float(tot_c)
                m_tracked = int(rng.binomial(m_copy, p_tracked))
                untracked_mass = m_copy - m_tracked
            else:
                m_tracked = m_copy
            p_cur = counts / max(float(np.sum(counts)), 1.0)
            new_c = _safe_multinomial(rng, m_tracked, p_cur)
            keep = new_c > 0
            c_k, id_k = new_c[keep], ids[keep]
            room = max(2 * N - c_k.size, 0)
            n_track = min(n_new, room)
            untracked_mass += (n_new - n_track)
            if n_track > 0:
                counts = np.concatenate([c_k, np.ones(n_track, np.int64)])
                ids = np.concatenate([id_k, np.arange(nxt, nxt + n_track, dtype=np.int64)])
                nxt += n_track
            else:
                counts, ids = c_k, id_k
            if counts.size > 2 * N:
                tk = np.argpartition(-counts, 2 * N - 1)[:2 * N]
                untracked_mass += int(np.sum(counts) - np.sum(counts[tk]))
                counts, ids = counts[tk], ids[tk]

            if h in h_set:
                x_all = np.log1p(tot_vol * (counts / float(M)))
                o_lat = np.argsort(-x_all, kind="stable")
                rk_lat = np.empty(x_all.size, float)
                rk_lat[o_lat] = np.arange(1, x_all.size + 1, dtype=float)
                z = np.log(np.clip((rk_lat - 0.5) / N, cr.Z_CLIP, 1.0))
                miss = rng.random(x_all.size) < cr._sigmoid(fit["a_abs"] + fit["b_abs"] * np.clip(z - fit["z_K"], -8.0, 2.0))
                x_obs = np.where(miss, np.nan, x_all)
                ok = np.flatnonzero(np.isfinite(x_obs))
                o = ok[np.argsort(-x_obs[ok], kind="stable")]
                rk_obs = np.full(x_all.size, np.nan, float)
                rk_obs[o] = np.arange(1, o.size + 1, dtype=float)
                med_sim = float(np.median(x_obs[o[:min(K, o.size)]])) if o.size else 0.0
                A_all = np.where(np.isfinite(x_obs), np.expm1(np.clip(x_obs, 0.0, 40.0)), 0.0)
                tot_K = max(float(np.sum(A_all[o[:min(K, o.size)]])), 1.0)

                orig_mask = ids < N
                orig_ids = ids[orig_mask]
                Xc_out[h][:, m] = -med_sim
                Ex_out[h][:, m] = True
                Xc_out[h][orig_ids, m] = x_all[orig_mask] - med_sim
                R_out[h][orig_ids, m] = rk_obs[orig_mask]
                S_out[h][orig_ids, m] = A_all[orig_mask] / tot_K
                Ex_out[h][orig_ids, m] = False
    return _pack_forecast_dict(Xc_out, R_out, S_out, Ex_out, horizons)


def forecast_r6_iniguez_flux(fit: dict, X_tr: np.ndarray, R_tr: np.ndarray, horizons: list[int], n_ens: int, seed: int) -> dict:
    rng = np.random.default_rng(seed)
    N = int(fit["N"])
    K = int(fit["K"])
    tau = float(fit["tau"])
    nu = float(fit["nu"])
    lad = np.asarray(fit["ladder_obs"], float)
    n_sub = 4
    p_rep = 1.0 - math.exp(-nu / n_sub)
    p_disp = 1.0 - math.exp(-tau / n_sub)

    x_last = X_tr[-1]
    with np.errstate(all="ignore"):
        x_mean = np.nanmean(X_tr, axis=0)
    score0 = np.where(np.isfinite(x_last), x_last, np.where(np.isfinite(x_mean), x_mean - 10.0, -20.0))
    init_order = np.argsort(-score0, kind="stable").astype(np.int64)

    max_h = max(horizons)
    h_set = set(horizons)
    Xc_out = {h: np.empty((N, n_ens), float) for h in horizons}
    R_out = {h: np.full((N, n_ens), np.nan, float) for h in horizons}
    S_out = {h: np.zeros((N, n_ens), float) for h in horizons}
    Ex_out = {h: np.zeros((N, n_ens), bool) for h in horizons}
    z_fixed = np.log(np.clip((np.arange(1, N + 1, dtype=float) - 0.5) / N, cr.Z_CLIP, 1.0))
    p_abs_fixed = cr._sigmoid(fit["a_abs"] + fit["b_abs"] * np.clip(z_fixed - fit["z_K"], -8.0, 2.0))

    for m in range(n_ens):
        slot_ids = init_order.copy()
        nxt = N
        for h in range(1, max_h + 1):
            for _ in range(n_sub):
                rep = rng.random(N) < p_rep
                nr = int(rep.sum())
                if nr:
                    slot_ids[rep] = np.arange(nxt, nxt + nr, dtype=np.int64)
                    nxt += nr
                disp = rng.random(N) < p_disp
                nd = int(disp.sum())
                if nd:
                    u = (np.arange(N, dtype=float) + 0.5) / N
                    u[disp] = rng.random(nd)
                    slot_ids = slot_ids[np.argsort(u, kind="mergesort")]

            if h in h_set:
                miss = rng.random(N) < p_abs_fixed
                x_obs = np.where(miss, np.nan, lad)
                ok = np.flatnonzero(np.isfinite(x_obs))
                o = ok[np.argsort(-x_obs[ok], kind="stable")]
                rk_obs = np.full(N, np.nan, float)
                rk_obs[o] = np.arange(1, o.size + 1, dtype=float)
                med_sim = float(np.median(x_obs[o[:min(K, o.size)]])) if o.size else float(lad[K // 2])
                A_all = np.where(np.isfinite(x_obs), np.expm1(np.clip(x_obs, 0.0, 40.0)), 0.0)
                tot_K = max(float(np.sum(A_all[o[:min(K, o.size)]])), 1.0)

                orig_mask = slot_ids < N
                orig_ids = slot_ids[orig_mask]
                Xc_out[h][:, m] = float(lad[-1]) - med_sim
                Ex_out[h][:, m] = True
                Xc_out[h][orig_ids, m] = lad[orig_mask] - med_sim
                R_out[h][orig_ids, m] = rk_obs[orig_mask]
                S_out[h][orig_ids, m] = A_all[orig_mask] / tot_K
                Ex_out[h][orig_ids, m] = False
    return _pack_forecast_dict(Xc_out, R_out, S_out, Ex_out, horizons)


# --------------------------------------------------------------------------- #
# Unified Goal 2 Evaluator (ensemble-median MAE for all arms)
# --------------------------------------------------------------------------- #
def eval_origin_universal(
    fc: dict, Xr_true: dict, R_true: dict, S_true: dict, S_T0: np.ndarray,
    K: int, horizons: list[int], cohorts: dict[str, np.ndarray],
    hd_idx: np.ndarray, hd_eval_idx: np.ndarray, n_ens: int,
) -> dict:
    out = {}
    for h in horizons:
        X_ens = fc[h]["X_cond"]
        R_ens = fc[h]["R"]
        S_ens = fc[h]["S"]
        lr_ens = g2mod._coarsen_log_rank(R_ens, K)
        lr_true = g2mod._coarsen_log_rank(R_true[h], K)

        h_res = {"strata": {}}
        for sname, idx in cohorts.items():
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
                med_mae = float(np.mean(np.abs(es[:, n_ens // 2] - yt)))
            else:
                xc = cov90 = width = med_mae = float("nan")
            lrc = float(np.mean(gold.fair_ensemble_crps(lr_true[idx], lr_ens[idx]))) if idx.size >= 10 else float("nan")
            h_res["strata"][sname] = dict(x_crps=xc, lr_crps=lrc, cov90=cov90, width=width, med_mae=med_mae)

        y_hd = (np.isfinite(R_true[h][hd_eval_idx]) & (R_true[h][hd_eval_idx] <= (K // 16))).astype(float)
        p_hd = np.mean(np.isfinite(R_ens[hd_eval_idx]) & (R_ens[hd_eval_idx] <= (K // 16)), axis=1)
        h_res["fbrier_hd"] = gold.fair_brier(y_hd, p_hd, n_ens)
        ds_true = S_true[h][hd_idx] - S_T0[hd_idx]
        ds_pred = np.mean(S_ens[hd_idx], axis=1) - S_T0[hd_idx]
        h_res["share_hd_mae_ppm"] = float(np.mean(np.abs(ds_pred - ds_true)) * 1e6)
        h_res["share_hd_corr"] = float(np.corrcoef(ds_pred, ds_true)[0, 1]) if (np.std(ds_true) > 1e-12 and np.std(ds_pred) > 1e-12) else 0.0
        out[str(h)] = h_res
    return out


# --------------------------------------------------------------------------- #
# Full Self-Test: Planted Recovery + End-to-End Smoke Test of ALL 9 Arms (G1+G2)
# --------------------------------------------------------------------------- #
def run_self_test():
    t0 = time.time()
    print("=== 1. PLANTED-RECOVERY & ID-REINDEX SELF-TEST ===", flush=True)
    # 1a. Exact persistent-ID re-indexing detects 100% replacement & exact dep_rate
    T_t, N_t, K_t = 104, 400, 100
    X_t = np.broadcast_to(np.linspace(10.0, 2.0, N_t)[None, :], (T_t, N_t)).copy()
    R_t = np.broadcast_to(np.arange(1, N_t + 1, dtype=float)[None, :], (T_t, N_t)).copy()
    ids_t = np.broadcast_to(np.arange(N_t, dtype=np.int64)[None, :], (T_t, N_t)).copy()
    ids_t[52:] += N_t
    cfg_t = dict(block=52, pres=0.8, W=13, H=26, gap=13, step=13, run_blk=26)
    st_t = structure_stats_id_aware(X_t, R_t, K_t, cfg_t, ids=ids_t)
    assert abs(st_t["turnover"]["10"] - 1.0) < 1e-9, f"ID turnover failed: {st_t['turnover']}"
    assert st_t["dep_rate"] < 0.05, f"Unexpected dep_rate artifact: {st_t['dep_rate']}"
    print(f"  [PASS] Persistent-ID re-index: turnover={st_t['turnover']['10']:.3f}, dep_rate={st_t['dep_rate']:.4f}")

    # 1b. Planted Iniguez Eqs. 3-4 recovery
    K_p, N_p, T_p = 400, 1600, 120
    tau_true, nu_true = 0.06, 0.015
    lad_p = 12.0 - 0.9 * np.log(np.arange(1, N_p + 1))
    fit_p = dict(tau=tau_true, nu=nu_true, N=N_p, K=K_p, a_abs=-20.0, b_abs=0.0, z_K=math.log((K_p - 0.5) / N_p), ladder_obs=lad_p)
    Xp, Rp, idsp = sim_r6_iniguez_flux(fit_p, T_p, seed=42)
    in_k_ids = [set(idsp[t, :K_p].tolist()) for t in range(T_p)]
    F_sim = float(np.mean([1.0 - len(in_k_ids[t] & in_k_ids[t - 1]) / K_p for t in range(1, T_p)]))
    p = K_p / N_p
    F_th = 1.0 - math.exp(-nu_true) * (p + (1.0 - p) * math.exp(-tau_true))
    st_r6 = structure_stats_id_aware(Xp, Rp, K_p, cfg_t, ids=idsp)
    print(f"  [PASS] Iniguez planted (tau={tau_true}, nu={nu_true}): F_sim={F_sim:.4f} vs F_th={F_th:.4f}; ID dep_rate={st_r6['dep_rate']:.4f} (no 0.91 slot artifact!)")
    assert abs(F_sim - F_th) < 0.01 and abs(st_r6["dep_rate"] - F_th) < 0.015

    # 1c. End-to-end Goal 1 + Goal 2 smoke test of ALL 9 ARMS on synthetic panel
    print("\n=== 2. END-TO-END SMOKE TEST OF ALL 9 ARMS (GOAL 1 + GOAL 2) ===", flush=True)
    rng = np.random.default_rng(123)
    T_s, N_s, K_s = 70, 800, 200
    L_s = 12.0 - 0.85 * np.log(np.arange(1, N_s + 1))
    X_s = np.empty((T_s, N_s), float)
    xi_s = np.zeros(N_s)
    for t in range(T_s):
        L_s = L_s + 0.08 * rng.standard_normal(N_s)
        xi_s = 0.85 * xi_s + 0.25 * rng.standard_normal(N_s)
        X_s[t] = L_s + xi_s + 0.20 * rng.standard_normal(N_s)
    R_s = _ranks_from_X(X_s)
    fl_s = np.full(T_s, float(N_s + 1))
    fits_s = fit_all_rivals(X_s[:50], R_s[:50], K_s, fl_s[:50], spec_b=None)
    horizons_s = [1, 4, 13]
    med_s = cr._top_k_center(X_s, R_s, K_s)[:, 0]
    Xr_s = X_s - med_s[:, None]
    A_s = np.expm1(np.clip(X_s, 0.0, 40.0))
    S_s = A_s / np.maximum(np.sum(np.where(R_s <= K_s, A_s, 0.0), axis=1, keepdims=True), 1.0)
    idx_all = np.arange(K_s)
    cohorts_s = {k: idx_all for k in ("all", "head_K16", "mid_K16_K2", "outer_K2_K", "vol_low", "vol_mid", "vol_high")}
    for an, sc, _ in RIVAL_ARMS:
        af = fits_s[an]
        if an in ("M0_R6", "P4_m3_9sc", "R1_gibrat_core", "R4_atlas_smooth"):
            filt = cr.filter_endpoints(X_s[:50], R_s[:50], af)
            fc = gold._forecast_exact_single_pass(filt, af, horizons_s, n_ens=11, seed=7)
        elif an == "R0_rw_raw":
            fc = forecast_r0_rw_raw(af, X_s[:50], R_s[:50], horizons_s, 11, 7)
        elif an == "R2_ar1_fixedhome":
            fc = forecast_r2_ar1_fixedhome(af, X_s[:50], R_s[:50], horizons_s, 11, 7)
        elif an == "R3_firm_gabaix":
            fc = forecast_r3_firm_gabaix(af, X_s[:50], R_s[:50], horizons_s, 11, 7)
        elif an == "R5_neutral_wf":
            fc = forecast_r5_neutral_wf(af, X_s[:50], R_s[:50], horizons_s, 11, 7)
        elif an == "R6_iniguez_flux":
            fc = forecast_r6_iniguez_flux(af, X_s[:50], R_s[:50], horizons_s, 11, 7)
        ev = eval_origin_universal(
            fc, {h: Xr_s[49 + h] for h in horizons_s}, {h: R_s[49 + h] for h in horizons_s},
            {h: S_s[49 + h] for h in horizons_s}, S_s[49], K_s, horizons_s, cohorts_s,
            np.arange(K_s // 16), np.arange(K_s // 4), 11,
        )
        assert np.isfinite(ev["4"]["strata"]["all"]["x_crps"]), f"NaN CRPS for {an}"
        assert np.isfinite(ev["4"]["strata"]["all"]["lr_crps"]), f"NaN logR CRPS for {an}"
        print(f"  [PASS] {an:<18}: h=4 X_CRPS={ev['4']['strata']['all']['x_crps']:.3f} logR={ev['4']['strata']['all']['lr_crps']:.3f} cov90={ev['4']['strata']['all']['cov90']:.3f}")

    # 3. Print calibrated rival parameters across the 3 DEVELOPMENT panels (fast!)
    print("\n=== 3. CALIBRATED RIVAL PARAMETERS ACROSS 3 DEVELOPMENT PANELS ===", flush=True)
    for pn in ALLOWED_PANELS:
        cfg = gold.PANELS[pn]
        data, sb = gold.load_cached(pn)
        X, R, fl, K = data["X"], data["R"], data["floors"], int(data["K"])
        fits = fit_all_rivals(X, R, K, fl, spec_b=sb if cfg["spec_b"] else None)
        print(f"\n--- {pn} (T={X.shape[0]}, K={K}, N={X.shape[1]}) ---", flush=True)
        print(f"  R0_rw_raw       : sigma_1w={fits['R0_rw_raw']['sigma_1w']:.4f}")
        print(f"  R1_gibrat_core  : sigma_L={fits['R1_gibrat_core'].sigma_L0:.4f}, phi={fits['R1_gibrat_core'].phi:.2f}, a_xi={fits['R1_gibrat_core'].a_xi:.3f}, a_obs={fits['R1_gibrat_core'].a_obs:.3f}")
        r2 = fits["R2_ar1_fixedhome"]
        print(f"  R2_ar1_fixedhome: rho={r2['rho']:.3f}, sd_xi={math.sqrt(r2['V_xi']):.4f}, sd_obs={math.sqrt(r2['so2']):.4f}")
        r3 = fits["R3_firm_gabaix"]
        print(f"  R3_firm_gabaix  : sigma_L0(b=0.20)={r3['params'].sigma_L0:.4f}, g_bar={r3['g_bar']:.5f}, floor={r3['floor']:.2f}")
        print(f"  R4_atlas_smooth : sigma_L={fits['R4_atlas_smooth'].sigma_L0:.4f} (with 6-step refined drift)")
        r5 = fits["R5_neutral_wf"]
        print(f"  R5_neutral_wf   : M_eff={r5['M_eff']:,} (c_K={r5['c_K']:.1f}, p_K={r5['p_K']:.2e}; diag 1w M={r5['M_eff_1w']:,}), mu_slide={r5['mu']:.5f}")
        r6 = fits["R6_iniguez_flux"]
        print(f"  R6_iniguez_flux : tau={r6['tau']:.4f}, nu={r6['nu']:.5f} | F_obs={r6['F_obs']:.4f} (fit {r6['F_fit']:.4f}), o_dot_obs={r6['o_dot_obs']:.5f} (fit {r6['od_fit']:.5f})")
    print(f"\n[All self-tests passed in {time.time()-t0:.1f}s]", flush=True)


# --------------------------------------------------------------------------- #
# Full 3-Panel Goal 1 (20 paired seeds) & Goal 2 (5 origins x M=39) Runners
# --------------------------------------------------------------------------- #
def run_goal1(panels: list[str], n_seeds: int = 20):
    t0 = time.time()
    out_path = OUT_DIR / ("rival_g1_" + "_".join(p.split("_")[0] for p in panels) + ".json" if len(panels) < 3 else "rival_g1_results.json")
    results = {"n_seeds": n_seeds, "arms": [a[0] for a in RIVAL_ARMS], "panels": {}}

    for pn in panels:
        tp = time.time()
        cfg = gold.PANELS[pn]
        data, sb = gold.load_cached(pn)
        X, R, fl, K = data["X"], data["R"], data["floors"], int(data["K"])
        T = X.shape[0]
        emp = structure_stats_id_aware(X, R, K, cfg)
        fits = fit_all_rivals(X, R, K, fl, spec_b=sb if cfg["spec_b"] else None)

        nb = T // cfg["block"]
        start = T - nb * cfg["block"]
        m_blk0 = gold.wmean(X, start, start + cfg["block"], min(cfg["pres"], 0.75))
        with np.errstate(all="ignore"):
            m_all = np.nanmean(X, axis=0)
        fill_v = float(np.nanmin(m_all))
        m_blk0 = np.where(np.isfinite(m_blk0), m_blk0, np.where(np.isfinite(m_all), m_all, fill_v))
        L0_obs = np.sort(m_blk0)[::-1]

        p_res = {"emp": emp, "arms": {}}
        print(f"\n=== GOAL 1 RIVAL BENCHMARK: {pn} ({n_seeds} seeds) ===", flush=True)
        print(f"  EMP: bnd={emp['boundary_ratio']:.3f} t10={emp['turnover']['10']:.3f} k64={emp['turnover'][str(K//64)]:.3f} "
              f"k4={emp['turnover'][str(K//4)]:.3f} r1={emp['occ_change']['1']:.3f} hd={emp['head_share']:.3f} dep={emp['dep_rate']:.4f}", flush=True)

        for an, sc, _ in RIVAL_ARMS:
            sims = []
            arm_fit = fits[an]
            if an in ("M0_R6", "P4_m3_9sc", "R1_gibrat_core", "R4_atlas_smooth"):
                p = arm_fit
                L0_dec = cr.deconvolve_starting_ladder(p, m_blk0, block=cfg["block"], iters=5)
                if an in ("M0_R6", "P4_m3_9sc", "R4_atlas_smooth"):
                    dz_d, dg_d, _ = cr._refine_drift_smooth(p, L0_dec)
                    p = cr.replace(p, drift_z=dz_d, drift_g=dg_d)
                for sd in range(n_seeds):
                    Xs, Rs, ids_s = cr.simulate_common_panel(p, L0_dec, T_sim=T, seed=300 + sd, apply_absence=True)
                    sims.append(structure_stats_id_aware(Xs, Rs, K, cfg, ids=ids_s))
            elif an == "R3_firm_gabaix":
                L0_dec = cr.deconvolve_starting_ladder(arm_fit["params"], m_blk0, block=cfg["block"], iters=5)
                for sd in range(n_seeds):
                    Xs, Rs, ids_s = sim_r3_firm_gabaix(arm_fit, L0_dec, T, seed=300 + sd)
                    sims.append(structure_stats_id_aware(Xs, Rs, K, cfg, ids=ids_s))
            elif an == "R0_rw_raw":
                for sd in range(n_seeds):
                    Xs, Rs, ids_s = sim_r0_rw_raw(arm_fit, L0_obs, T, seed=300 + sd)
                    sims.append(structure_stats_id_aware(Xs, Rs, K, cfg, ids=ids_s))
            elif an == "R2_ar1_fixedhome":
                for sd in range(n_seeds):
                    Xs, Rs, ids_s = sim_r2_ar1_fixedhome(arm_fit, L0_obs, T, seed=300 + sd)
                    sims.append(structure_stats_id_aware(Xs, Rs, K, cfg, ids=ids_s))
            elif an == "R5_neutral_wf":
                for sd in range(n_seeds):
                    Xs, Rs, ids_s = sim_r5_neutral_wf(arm_fit, L0_obs, T, seed=300 + sd)
                    sims.append(structure_stats_id_aware(Xs, Rs, K, cfg, ids=ids_s))
            elif an == "R6_iniguez_flux":
                for sd in range(n_seeds):
                    Xs, Rs, ids_s = sim_r6_iniguez_flux(arm_fit, T, seed=300 + sd)
                    sims.append(structure_stats_id_aware(Xs, Rs, K, cfg, ids=ids_s))

            agg = gold._agg_structure_sims(sims)
            agg["frac_clipped_40"] = dict(median=float(np.median([s["frac_clipped_40"] for s in sims])))
            p_res["arms"][an] = dict(sc=sc, agg=agg)
            print(
                f"  {an:<18} ({sc:2d}) | bnd={agg['boundary_ratio']['median']:5.3f} "
                f"t10={agg['turnover']['10']['median']:5.3f} k64={agg['turnover'][str(K//64)]['median']:5.3f} "
                f"k4={agg['turnover'][str(K//4)]['median']:5.3f} r1={agg['occ_change']['1']['median']:5.3f} "
                f"hd={agg['head_share']['median']:5.3f} dep={agg['dep_rate']['median']:6.4f} "
                f"maxX={agg['max_X']['median']:5.1f}",
                flush=True,
            )
        results["panels"][pn] = p_res
        print(f"  [{pn} Goal 1 done in {time.time()-tp:.1f}s]", flush=True)

    results["elapsed_sec"] = round(time.time() - t0, 1)
    out_path.write_text(json.dumps(results, indent=2))
    print(f"Saved {out_path} ({time.time()-t0:.1f}s)", flush=True)


def run_goal2(panels: list[str], n_ens: int = 39):
    t0 = time.time()
    t90 = float(t_dist.ppf(0.90, df=4))
    out_path = OUT_DIR / ("rival_g2_" + "_".join(p.split("_")[0] for p in panels) + ".json" if len(panels) < 3 else "rival_g2_results.json")
    results = {"n_ens": n_ens, "arms": [a[0] for a in RIVAL_ARMS], "panels": {}}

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

        arm_names = [a[0] for a in RIVAL_ARMS]
        per_origin = {an: [] for an in arm_names}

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

            fits = fit_all_rivals(X_tr, R_tr, K, fl_tr, spec_b=sb if cfg["spec_b"] else None)
            sd_o = 9000 + 100 * oi

            for an in arm_names:
                af = fits[an]
                if an in ("M0_R6", "P4_m3_9sc", "R1_gibrat_core", "R4_atlas_smooth"):
                    filt = cr.filter_endpoints(X_tr, R_tr, af)
                    fc = gold._forecast_exact_single_pass(filt, af, horizons, n_ens=n_ens, seed=sd_o)
                elif an == "R0_rw_raw":
                    fc = forecast_r0_rw_raw(af, X_tr, R_tr, horizons, n_ens, sd_o)
                elif an == "R2_ar1_fixedhome":
                    fc = forecast_r2_ar1_fixedhome(af, X_tr, R_tr, horizons, n_ens, sd_o)
                elif an == "R3_firm_gabaix":
                    fc = forecast_r3_firm_gabaix(af, X_tr, R_tr, horizons, n_ens, sd_o)
                elif an == "R5_neutral_wf":
                    fc = forecast_r5_neutral_wf(af, X_tr, R_tr, horizons, n_ens, sd_o)
                elif an == "R6_iniguez_flux":
                    fc = forecast_r6_iniguez_flux(af, X_tr, R_tr, horizons, n_ens, sd_o)

                ev = eval_origin_universal(fc, Xr_true, R_true, S_true, S_T0, K, horizons, cohorts, head_idx, hd_eval_idx, n_ens)
                per_origin[an].append(ev)

        p_out = {"origins": origins, "horizons": horizons, "arms": {}}
        base_orig = per_origin["P4_m3_9sc"]
        hl = str(horizons[-1])
        print(f"\n=== GOAL 2 RIVAL BENCHMARK: {pn} (5 origins x M={n_ens}, vs P4_m3_9sc, showing h=4 & h={hl}) ===", flush=True)

        for an, sc, _ in RIVAL_ARMS:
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
            s4 = a_sum["by_h"]["4"]["strata"]
            sL = a_sum["by_h"][hl]["strata"]
            print(
                f"  {an:<18} ({sc:2d}) | h4: X={s4['all']['x_crps_rel_pct']:+6.1f}% R={s4['all']['lr_crps_rel_pct']:+6.1f}% c90={s4['all']['cov90']:.3f} | "
                f"h{hl}: X={sL['all']['x_crps_rel_pct']:+6.1f}% (HD {sL['head_K16']['x_crps_rel_pct']:+6.1f}% VLO {sL['vol_low']['x_crps_rel_pct']:+6.1f}%) "
                f"R={sL['all']['lr_crps_rel_pct']:+6.1f}% c90={sL['all']['cov90']:.3f} fBr={a_sum['by_h'][hl]['fbrier_hd']:.4f}",
                flush=True,
            )
        results["panels"][pn] = p_out
        print(f"  [{pn} Goal 2 done in {time.time()-tp:.1f}s]", flush=True)

    results["elapsed_sec"] = round(time.time() - t0, 1)
    out_path.write_text(json.dumps(results, indent=2))
    print(f"Saved {out_path} ({time.time()-t0:.1f}s)", flush=True)


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "--self-test"
    if mode == "--self-test":
        run_self_test()
    elif mode == "--g1":
        panels = sys.argv[2].split(",") if len(sys.argv) > 2 else list(ALLOWED_PANELS)
        for p in panels:
            assert p in ALLOWED_PANELS, f"Disallowed panel: {p}"
        run_goal1(panels)
    elif mode == "--g2":
        panels = sys.argv[2].split(",") if len(sys.argv) > 2 else list(ALLOWED_PANELS)
        for p in panels:
            assert p in ALLOWED_PANELS, f"Disallowed panel: {p}"
        run_goal2(panels)
    else:
        raise SystemExit(f"Unknown mode: {mode}")
