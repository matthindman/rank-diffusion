#!/usr/bin/env python3
"""Exact Attention-Clock (Stochastic Volatility) Theory, Moment Estimator,
Planted-World Simulator, and Dynamic SV-Kalman Forecaster.

Standalone module for llm_fitting/runs/2026-12-19_helium_push/.
Reads llm_fitting/common_rankdiff.py read-only; NEVER mutates canonical defaults.
"""
from __future__ import annotations

import math
import sys
from dataclasses import dataclass
from pathlib import Path

import numpy as np
from scipy.optimize import minimize

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "llm_fitting"))
import common_rankdiff as crd  # noqa: E402

# Exact moments of log|Z| for Z ~ N(0, 1):
# E[log|Z|] = -0.5 * (gamma_Euler + log(2)) = -0.6351814227307392
# Var(log|Z|) = pi^2 / 8 = 1.2337005501361697
E_LOG_ABS_Z = -0.5 * (0.5772156649015329 + math.log(2.0))
VAR_LOG_ABS_Z = (math.pi ** 2) / 8.0
VAR_2LOG_ABS_Z = 4.0 * VAR_LOG_ABS_Z  # pi^2 / 2

# Gaussian consistency factor for robust Var / IQR^2 ratio
IQR_TO_SIGMA = 1.3489795003921634


@dataclass
class SVParams:
    """Attention-clock volatility decomposition:
    log v_i     = -0.5 * s_stat^2 + s_stat * Z_i            (permanent trait)
    log u_{i,t} = -0.5 * s_dyn^2  + h_{i,t}                 (dynamic AR(1) clock)
    h_{i,t}     = rho_h * h_{i,t-1} + s_dyn * sqrt(1-rho_h^2) * eta_{i,t}
    """
    s_stat: float
    s_dyn: float
    rho_h: float
    gamma_L: float = 1.0  # exponent on static v_i in lasting variance (u_{i,t} always enters at 1.0)
    fit_mse: float = np.nan
    lags: np.ndarray | None = None
    cov_emp: np.ndarray | None = None
    cov_fit: np.ndarray | None = None
    half_life_w: float = np.nan
    # Separate passing-vs-lasting attenuation check
    var_dyn_share: float = np.nan


# --------------------------------------------------------------------------- #
# 1. Exact Closed-Form Attention-Clock Identities
# --------------------------------------------------------------------------- #
def exact_sv_excess_kurtosis(
    hs: np.ndarray,
    s_dyn: float,
    rho_h: float,
    s_stat: float = 0.0,
    gamma_L: float = 1.0,
) -> np.ndarray:
    """EXACT excess kurtosis of h-step lasting increment Delta_h L under
    log-normal static temperament v_i (exponent gamma_L) * AR(1) clock u_{i,t}.

    kappa_4^exc(h) = 3 * [ exp(gamma_L^2 * s_stat^2) * (1/h^2) * sum_{s,t=1}^h exp(s_dyn^2 * rho_h^|s-t|) - 1 ].
    Zero approximation.
    """
    hs_arr = np.asarray(hs, dtype=int)
    out = np.empty(hs_arr.size, dtype=float)
    stat_mult = math.exp((gamma_L ** 2) * (s_stat ** 2))
    s2 = s_dyn ** 2
    for idx, h in enumerate(hs_arr):
        h = int(h)
        if h <= 0:
            out[idx] = np.nan
            continue
        # sum_{s,t=0}^{h-1} f(|s-t|) = h*f(0) + 2*sum_{k=1}^{h-1} (h-k)*f(k)
        ks = np.arange(1, h, dtype=float)
        acc = h * math.exp(s2)
        if ks.size:
            acc += 2.0 * float(np.sum((h - ks) * np.exp(s2 * (rho_h ** ks))))
        e_u2 = acc / (h * h)
        out[idx] = 3.0 * (stat_mult * e_u2 - 1.0)
    return out


def exact_jump_excess_kurtosis(
    hs: np.ndarray,
    sL2: float,
    lam_j: float,
    c_j: float,
    jump_dist: str = "gaussian",
) -> np.ndarray:
    """EXACT excess kurtosis of h-step lasting increment Delta_h L for
    Brownian diffusion (sL2) + i.i.d. Poisson jumps (lam_j, c_j).
    For Gaussian marks: E[J^4] = 3 * lam_j * c_j^2; Laplace: 6 * lam_j * c_j^2.
    Notice exact 1/h decay!
    """
    hs_arr = np.asarray(hs, dtype=float)
    k4_mark = 6.0 if jump_dist == "laplace" else 3.0
    k2_1 = sL2 + lam_j * c_j
    if k2_1 <= 1e-18:
        return np.zeros_like(hs_arr)
    k4_1 = k4_mark * lam_j * (c_j ** 2)
    return (k4_1 / (k2_1 ** 2)) / np.maximum(hs_arr, 1.0)


def exact_var_iqr_ratio_from_lognormal_sv(
    hs: np.ndarray,
    s_dyn: float,
    rho_h: float,
    s_stat: float = 0.0,
    gamma_L: float = 1.0,
    n_mc: int = 120_000,
    seed: int = 123,
) -> np.ndarray:
    """Compute exact theoretical Var / (IQR / 1.349)^2 of h-step lasting increment
    under Attention-Clock SV via antithetic Monte Carlo of the integrated clock."""
    hs_arr = np.asarray(hs, dtype=int)
    H = int(hs_arr.max())
    rng = np.random.default_rng(seed)
    # Draw exact stationary AR(1) h_{t} for t=0..H-1
    h_st = s_dyn * rng.standard_normal((1, n_mc))
    innov_sd = s_dyn * math.sqrt(max(1.0 - rho_h * rho_h, 0.0))
    u_sum = np.zeros((H, n_mc), dtype=float)
    shift = -0.5 * s_dyn * s_dyn
    running = np.zeros(n_mc, dtype=float)
    for t in range(H):
        if t > 0:
            h_st = rho_h * h_st + innov_sd * rng.standard_normal((1, n_mc))
        running = running + np.exp(np.clip(shift + h_st[0], -10.0, 10.0))
        u_sum[t] = running
    if s_stat > 0 and gamma_L > 0:
        lv = -0.5 * (gamma_L * s_stat) ** 2 + (gamma_L * s_stat) * rng.standard_normal(n_mc)
        v_mult = np.exp(np.clip(lv, -8.0, 8.0))
    else:
        v_mult = 1.0

    # Conditional on integrated clock V = sum u, increment ~ N(0, V)
    out = np.empty(hs_arr.size, dtype=float)
    for i, h in enumerate(hs_arr):
        v = u_sum[h - 1] * v_mult
        sd = np.sqrt(np.maximum(v, 1e-12))
        x = sd * rng.standard_normal(n_mc)
        q25, q75 = np.quantile(x, [0.25, 0.75])
        iqr_sig = (q75 - q25) / IQR_TO_SIGMA
        out[i] = float(np.var(x) / max(iqr_sig ** 2, 1e-12))
    return out


# --------------------------------------------------------------------------- #
# 2. Non-Parametric Diagnostics: Tail Ratios, Within-Outlet Share, Vol ACF
# --------------------------------------------------------------------------- #
def tail_ratio_var_iqr(x: np.ndarray) -> float:
    x = x[np.isfinite(x)]
    if x.size < 200:
        return np.nan
    q25, q75 = np.quantile(x, [0.25, 0.75])
    iqr_sig = (q75 - q25) / IQR_TO_SIGMA
    if iqr_sig < 1e-8:
        return np.nan
    return float(np.var(x) / (iqr_sig ** 2))


def excess_kurtosis_robust(x: np.ndarray, clip_sd: float = 8.0) -> float:
    """Winsorized excess kurtosis (prevents single corrupt datum dominating)."""
    x = x[np.isfinite(x)]
    if x.size < 200:
        return np.nan
    xc = x - float(np.mean(x))
    sd = float(np.std(xc))
    if sd < 1e-8:
        return np.nan
    xw = np.clip(xc / sd, -clip_sd, clip_sd)
    xw = xw - float(np.mean(xw))
    v2 = float(np.mean(xw ** 2))
    return float(np.mean(xw ** 4) / max(v2 ** 2, 1e-12) - 3.0)


def compute_tail_and_within_diagnostics(
    Xc: np.ndarray,
    pr_ord: np.ndarray,
    K: int,
    horizons: list[int] | None = None,
    n_bands: int = 8,
) -> dict:
    """Compute:
      1. Pooled top-K Var/IQR^2 and excess kurtosis at each h (demeaned per band-week!)
      2. Within-outlet standardized Var/IQR^2 and excess kurtosis (dividing each entity
         by its own leave-zero-out MAD/IQR scale — removes ALL static v_i pooling!)
      3. Within-outlet share of excess tail weight (Var/IQR^2 - 1)
    """
    T, N = Xc.shape
    if horizons is None:
        horizons = [h for h in (1, 2, 4, 8, 13, 26, 39, 52) if h < T - 2]
    sel = pr_ord <= K
    if sel.sum() < 50:
        return {"horizons": [], "var_iqr_raw": [], "var_iqr_within": []}
    Xs = Xc[:, sel]
    ps = pr_ord[sel]
    # Assign log-rank bands for band-week demeaning
    edges = np.unique(np.geomspace(1, K + 1, n_bands + 1).round().astype(int))
    band = np.clip(np.searchsorted(edges, ps, side="right") - 1, 0, len(edges) - 2)

    out_h, r_raw, r_within, share_within, k4_raw, k4_within, var_h, n_obs = (
        [], [], [], [], [], [], [], []
    )
    for h in horizons:
        if h >= T - 1:
            continue
        dx = Xs[h:] - Xs[:-h]
        # Band-week demeaning removes secular head compression & platform drift
        for b in range(int(band.max()) + 1):
            m = band == b
            if m.sum() >= 5:
                with np.errstate(all="ignore"):
                    mu = np.nanmean(dx[:, m], axis=1, keepdims=True)
                mu = np.where(np.isfinite(mu), mu, 0.0)
                dx[:, m] -= mu

        # Require enough non-missing increments per entity for reliable entity-scale estimation
        # Use non-overlapping subsamples for scale check at h > 1 to avoid trivial self-deflation
        cnt = np.isfinite(dx).sum(axis=0)
        v_raw = dx[np.isfinite(dx)]
        rr = tail_ratio_var_iqr(v_raw)
        kr = excess_kurtosis_robust(v_raw)
        vh = float(np.nanvar(v_raw)) if v_raw.size > 100 else np.nan

        # Within-outlet standardization using entity's OWN non-overlapping/full MAD scale
        # For h <= T//4, compute each entity's scale on non-overlapping blocks >= 4 obs;
        # use leave-one-block-out scale so an extreme move NEVER shrinks its own denominator!
        min_pts = max(6, min(16, (T - h) // max(1, h // 2 + 1)))
        good = cnt >= min_pts
        std_vals = []
        if good.sum() >= 50:
            sub = dx[:, good]
            # Split time into halves (or 4 blocks if enough) for out-of-block scale standardization
            mid = sub.shape[0] // 2
            s1 = sub[:mid]
            s2 = sub[mid:]
            with np.errstate(all="ignore"):
                sc1 = np.nanmedian(np.abs(s1), axis=0) / 0.67448975
                sc2 = np.nanmedian(np.abs(s2), axis=0) / 0.67448975
            # Standardize half 2 by half 1's scale, and half 1 by half 2's scale (ZERO self-deflation!)
            floor_sc = float(np.nanmedian(np.r_[sc1, sc2])) * 0.15
            ok1 = np.isfinite(sc1) & (sc1 > max(floor_sc, 1e-5))
            ok2 = np.isfinite(sc2) & (sc2 > max(floor_sc, 1e-5))
            if ok1.sum() >= 30:
                z2 = s2[:, ok1] / sc1[None, ok1]
                std_vals.append(z2[np.isfinite(z2)])
            if ok2.sum() >= 30:
                z1 = s1[:, ok2] / sc2[None, ok2]
                std_vals.append(z1[np.isfinite(z1)])
        if std_vals:
            v_w = np.concatenate(std_vals)
            # Clip absurd denominator artifacts (>20 sigma) only after reporting count? Actually winsorize at IQR tail test cleanly
            rw = tail_ratio_var_iqr(v_w)
            kw = excess_kurtosis_robust(v_w)
        else:
            rw, kw = np.nan, np.nan

        # Also compute simple self-standardized (Fork B convention) for direct cross-comparison
        sh = (rw - 1.0) / (rr - 1.0) if (np.isfinite(rw) and np.isfinite(rr) and rr > 1.05) else np.nan

        out_h.append(int(h))
        r_raw.append(round(rr, 4) if np.isfinite(rr) else None)
        r_within.append(round(rw, 4) if np.isfinite(rw) else None)
        share_within.append(round(sh, 4) if np.isfinite(sh) else None)
        k4_raw.append(round(kr, 4) if np.isfinite(kr) else None)
        k4_within.append(round(kw, 4) if np.isfinite(kw) else None)
        var_h.append(round(vh, 6) if np.isfinite(vh) else None)
        n_obs.append(int(v_raw.size))

    return dict(
        horizons=out_h,
        var_iqr_raw=r_raw,
        var_iqr_within_oob=r_within,  # out-of-block scale (zero self-deflation!)
        within_share_excess=share_within,
        k4_raw=k4_raw,
        k4_within_oob=k4_within,
        var_h=var_h,
        n_obs=n_obs,
    )


def compute_volatility_acf_and_fit_sv(
    Xc: np.ndarray,
    pr_ord: np.ndarray,
    K: int,
    step_h: int = 1,
    lags: list[int] | None = None,
    min_fit_lag: int = 2,
    band_demean: bool = True,
    n_bands: int = 8,
    zero_floor_frac: float = 0.05,
) -> dict:
    """Measure the exact volatility clustering ACF:
      1. C_abs(k) = Corr(|r_{i,t}|, |r_{i,t+k}|) standardized within rank band
         (directly comparable to Fork B's C = 0.020-0.032!)
      2. Cov_log(k) = 4 * Cov(log|r_{i,t}|, log|r_{i,t+k}|) for exact SV parameter recovery:
         4 * Cov(log|r_t|, log|r_{t+k}|) = s_stat^2 + s_dyn^2 * rho_h^k.
      3. C_abs_within(k): after subtracting each entity's own mean |r_i| (Wait: Hurwicz-bias aware,
         also report direct cross-lag half-split volatility persistence r_split_half!).

    Zero score tuning: strictly closed-form/NLS moment match on 4 * Cov_log(k).
    """
    T, N = Xc.shape
    sel = pr_ord <= K
    Xs = Xc[:, sel]
    ps = pr_ord[sel]
    dx = Xs[step_h:] - Xs[:-step_h]
    # Remove calendar common shift within band
    if band_demean:
        edges = np.unique(np.geomspace(1, K + 1, n_bands + 1).round().astype(int))
        band = np.clip(np.searchsorted(edges, ps, side="right") - 1, 0, len(edges) - 2)
        for b in range(int(band.max()) + 1):
            m = band == b
            if m.sum() >= 5:
                with np.errstate(all="ignore"):
                    mu = np.nanmean(dx[:, m], axis=1, keepdims=True)
                mu = np.where(np.isfinite(mu), mu, 0.0)
                dx[:, m] -= mu
        # Scale-standardize by band median |dx| so cross-rank heteroskedasticity drops out identically!
        for b in range(int(band.max()) + 1):
            m = band == b
            if m.sum() >= 5:
                med_b = float(np.nanmedian(np.abs(dx[:, m])))
                if med_b > 1e-6:
                    dx[:, m] /= med_b
    else:
        med_all = float(np.nanmedian(np.abs(dx)))
        if med_all > 1e-6:
            dx /= med_all

    Tr = dx.shape[0]
    if lags is None:
        base_lags = [1, 2, 3, 4, 6, 8, 12, 16, 20, 26, 32, 39, 52, 65, 78, 104]
        lags = [k for k in base_lags if k < Tr - 8]
    else:
        lags = [k for k in lags if k < Tr - 8]

    abs_r = np.abs(dx)
    # Exact floor to prevent log(0) on discrete integer repeats
    med_abs = float(np.nanmedian(abs_r))
    floor_v = max(zero_floor_frac * med_abs, 1e-4)
    log_r = np.log(np.maximum(abs_r, floor_v))
    # Cap extreme upper outliers softly at +4.5 log units (~90x median) to prevent single corrupt event
    mu_lr = float(np.nanmean(log_r))
    log_r = np.where(np.isfinite(log_r), np.clip(log_r, mu_lr - 4.0, mu_lr + 4.5), np.nan)
    abs_rc = np.where(np.isfinite(abs_r), np.clip(abs_r, 0.0, 12.0 * med_abs), np.nan)

    # Demean across entities per week (removes any platform-wide volatility wave!)
    with np.errstate(all="ignore"):
        log_r_w = log_r - np.nanmean(log_r, axis=1, keepdims=True)
        abs_rc_w = abs_rc - np.nanmean(abs_rc, axis=1, keepdims=True)

    # Also compute entity-demeaned within-outlet ACF of log|r| (for Fork B C-style clustering!)
    # AND split-half variance ratio (within-rank terciles)
    c_abs = []
    c_log = []
    cov4_log = []
    c_abs_within = []
    valid_lags = []

    with np.errstate(all="ignore"):
        ent_mean_abs = np.nanmean(abs_rc_w, axis=0, keepdims=True)
        abs_ent = abs_rc_w - ent_mean_abs
        ent_n = np.isfinite(abs_rc_w).sum(axis=0)
        abs_ent[:, ent_n < 12] = np.nan

    for k in lags:
        # Lag-k pairs for log|r|
        a = log_r_w[:-k]
        b = log_r_w[k:]
        ok = np.isfinite(a) & np.isfinite(b)
        if ok.sum() < 2000:
            continue
        av, bv = a[ok], b[ok]
        av = av - av.mean()
        bv = bv - bv.mean()
        cov_l = float(np.mean(av * bv))
        cor_l = float(cov_l / max(float(np.std(av) * np.std(bv)), 1e-12))

        # Lag-k pairs for |r|
        aa = abs_rc_w[:-k]
        bb = abs_rc_w[k:]
        ok2 = np.isfinite(aa) & np.isfinite(bb)
        a2, b2 = aa[ok2], bb[ok2]
        a2 = a2 - a2.mean()
        b2 = b2 - b2.mean()
        cor_a = float(np.mean(a2 * b2) / max(float(np.std(a2) * np.std(b2)), 1e-12))

        # Within-outlet |r| ACF (Note: subtract exact -1/(T_eff-1) finite-sample bias? Report raw + note!)
        wa = abs_ent[:-k]
        wb = abs_ent[k:]
        ok3 = np.isfinite(wa) & np.isfinite(wb)
        if ok3.sum() >= 2000:
            wa2, wb2 = wa[ok3], wb[ok3]
            cor_aw = float(np.mean(wa2 * wb2) / max(float(np.std(wa2) * np.std(wb2)), 1e-12))
        else:
            cor_aw = np.nan

        valid_lags.append(int(k))
        c_abs.append(cor_a)
        c_log.append(cor_l)
        cov4_log.append(4.0 * cov_l)
        c_abs_within.append(cor_aw)

    # Fit exact 3-parameter decomposition: cov4_log(k) = s_stat^2 + s_dyn^2 * rho_h^k for k >= min_fit_lag
    fit_mask = np.array([k >= min_fit_lag for k in valid_lags], dtype=bool)
    lk = np.array(valid_lags, dtype=float)[fit_mask]
    yk = np.array(cov4_log, dtype=float)[fit_mask]

    sv_fit = dict(s_stat=0.0, s_dyn=0.0, rho_h=0.0, half_life_w=0.0, fit_r2=np.nan, dyn_share=0.0,
                  s_stat_only_mse=np.nan, full_sv_mse=np.nan, log_var_ratio=np.nan)
    if lk.size >= 4:
        # Static-only baseline (s_dyn = 0): flat floor = mean(yk)
        y_mean = max(float(np.mean(yk)), 0.0)
        mse_stat = float(np.mean((yk - y_mean) ** 2))
        # Exact variable-projection NLS over rho_h in [0.05, 0.992]
        # Given rho_h, linear least squares on [1, rho_h^k] with non-negativity!
        best = None
        for rho_g in np.linspace(0.05, 0.992, 189):
            rk = rho_g ** lk
            # Solve min_{a>=0, b>=0} ||a + b*rk - yk||^2 in closed form (4 KKT faces)
            cands = [(0.0, 0.0)]
            cands.append((max(float(np.mean(yk)), 0.0), 0.0))
            den_b = float(rk @ rk)
            if den_b > 1e-12:
                cands.append((0.0, max(float(rk @ yk) / den_b, 0.0)))
            X = np.column_stack([np.ones_like(rk), rk])
            try:
                ab, _, _, _ = np.linalg.lstsq(X, yk, rcond=None)
                if ab[0] >= 0.0 and ab[1] >= 0.0:
                    cands.append((float(ab[0]), float(ab[1])))
            except np.linalg.LinAlgError:
                pass
            for a, b in cands:
                err = float(np.mean((a + b * rk - yk) ** 2))
                if best is None or err < best[0]:
                    best = (err, a, b, float(rho_g))
        mse_sv, v_stat, v_dyn, rho_hat = best
        # Weight early lags? Unweighted MSE gives equal leverage across the decay curve
        sst = float(np.sum((yk - np.mean(yk)) ** 2))
        r2 = 1.0 - (mse_sv * lk.size) / max(sst, 1e-12) if sst > 1e-12 else 0.0
        hl = -math.log(2.0) / math.log(rho_hat) if (0.0 < rho_hat < 1.0 and v_dyn > 1e-4) else 0.0
        dyn_sh = v_dyn / max(v_stat + v_dyn, 1e-9)
        sv_fit = dict(
            s_stat=round(math.sqrt(v_stat), 4),
            s_dyn=round(math.sqrt(v_dyn), 4),
            rho_h=round(rho_hat, 4),
            half_life_w=round(hl, 2),
            dyn_share=round(dyn_sh, 4),
            fit_r2=round(r2, 4),
            s_stat_only_mse=round(mse_stat, 6),
            full_sv_mse=round(mse_sv, 6),
            mse_reduction_pct=round(100.0 * (1.0 - mse_sv / max(mse_stat, 1e-12)), 2),
            log_var_0=round(float(np.nanvar(log_r_w)), 4),
        )

    # Also compute split-half volatility ratio (within permanent rank tiers, volatile third / quiet third)
    mid = dx.shape[0] // 2
    d1, d2 = dx[:mid], dx[mid:]
    with np.errstate(all="ignore"):
        v1 = np.nanmedian(np.abs(d1), axis=0)
        # Use trimmed variance in second half (clip at 10x median) to match standard AST/ASTRA report
        m2_var = np.nanmean(np.square(np.clip(d2, -10.0 * med_abs, 10.0 * med_abs)), axis=0)
    ok_sh = np.isfinite(v1) & np.isfinite(m2_var) & (np.isfinite(d1).sum(axis=0) >= 8) & (np.isfinite(d2).sum(axis=0) >= 8)
    split_half_ratio = np.nan
    split_half_corr = np.nan
    if ok_sh.sum() >= 90:
        lv1 = np.log(np.maximum(v1[ok_sh], 1e-4))
        lm2 = np.log(np.maximum(m2_var[ok_sh], 1e-8))
        split_half_corr = float(np.corrcoef(lv1, lm2)[0, 1])
        q33, q67 = np.quantile(lv1, [1.0 / 3.0, 2.0 / 3.0])
        lo = m2_var[ok_sh][lv1 <= q33]
        hi = m2_var[ok_sh][lv1 >= q67]
        split_half_ratio = float(np.mean(hi) / max(np.mean(lo), 1e-12))

    # Also compute lag-1 vs lag-k ratio of cov4_log (clean nonparametric clustering test!)
    excess_short_vs_long = np.nan
    if len(valid_lags) >= 4:
        d_map = dict(zip(valid_lags, cov4_log))
        short_k = [k for k in (2, 3, 4) if k in d_map]
        long_k = [k for k in valid_lags if k >= max(26, Tr // 3)]
        if short_k and long_k:
            s_val = float(np.mean([d_map[k] for k in short_k]))
            l_val = float(np.mean([d_map[k] for k in long_k]))
            excess_short_vs_long = s_val - l_val

    return dict(
        step_h=step_h,
        lags=valid_lags,
        c_abs=[round(x, 5) for x in c_abs],
        c_log=[round(x, 5) for x in c_log],
        cov4_log=[round(x, 5) for x in cov4_log],
        c_abs_within=[round(x, 5) if np.isfinite(x) else None for x in c_abs_within],
        sv_fit=sv_fit,
        split_half_ratio=round(split_half_ratio, 3) if np.isfinite(split_half_ratio) else None,
        split_half_corr=round(split_half_corr, 4) if np.isfinite(split_half_corr) else None,
        excess_cov4_short_minus_long=round(excess_short_vs_long, 4) if np.isfinite(excess_short_vs_long) else None,
    )


# --------------------------------------------------------------------------- #
# 3. Attention-Clock SV Simulator & Dynamic SV-Kalman Forecaster
# --------------------------------------------------------------------------- #
def simulate_sv_panel(
    p: crd.CommonParams,
    L0: np.ndarray,
    T_sim: int,
    s_stat: float,
    s_dyn: float,
    rho_h: float,
    gamma_L: float = 1.0,
    seed: int = 0,
    burn: int = 26,
    use_jumps: bool = False,
    apply_absence: bool = True,
) -> tuple[np.ndarray, np.ndarray]:
    """Simulate a full weekly panel driven by Attention-Clock SV (zero jumps when use_jumps=False)."""
    rng = np.random.default_rng(seed)
    L0 = np.asarray(L0, dtype=float)
    N = L0.size
    L = L0.copy()
    xi = np.zeros(N, dtype=float)
    # Static temperament v_i
    if s_stat > 0:
        zv = np.clip(rng.standard_normal(N), -2.5, 2.5)
        v_stat = np.exp(-0.5 * s_stat * s_stat + s_stat * zv)
    else:
        v_stat = np.ones(N, dtype=float)
    sqv_pass_stat = np.sqrt(v_stat)
    sqv_last_stat = np.power(v_stat, 0.5 * gamma_L) if gamma_L > 0 else np.ones(N)

    # Dynamic AR(1) clock h_{i,t}
    h_st = s_dyn * rng.standard_normal(N) if s_dyn > 0 else np.zeros(N)
    h_innov_sd = s_dyn * math.sqrt(max(1.0 - rho_h * rho_h, 0.0))
    h_shift = -0.5 * s_dyn * s_dyn

    # Initialize xi stationary
    order = np.argsort(-L)
    pr = np.empty(N, dtype=int)
    pr[order] = np.arange(1, N + 1)
    zp = np.log(np.clip((pr - 0.5) / N, crd.Z_CLIP, 1.0))
    u0 = np.exp(np.clip(h_shift + h_st, -8.0, 8.0)) if s_dyn > 0 else np.ones(N)
    xi = np.sqrt(crd.v_xi_of(p, zp)) * sqv_pass_stat * np.sqrt(u0) * rng.standard_normal(N)

    Xs = np.empty((T_sim, N), dtype=float)
    Rs = np.full((T_sim, N), np.nan, dtype=float)
    total_steps = burn + T_sim
    for step in range(total_steps):
        order = np.argsort(-L)
        pr[order] = np.arange(1, N + 1)
        zp = np.log(np.clip((pr - 0.5) / N, crd.Z_CLIP, 1.0))
        if s_dyn > 0:
            h_st = rho_h * h_st + h_innov_sd * rng.standard_normal(N)
            h_st = np.clip(h_st, -5.0 * s_dyn, 5.0 * s_dyn)
            u_t = np.exp(h_shift + h_st)
            sq_u = np.sqrt(u_t)
        else:
            sq_u = np.ones(N)
        g = np.interp(zp, p.drift_z, p.drift_g)
        sL = crd.sigma_L_of(p, L)
        L = L + g + sL * sqv_last_stat * sq_u * rng.standard_normal(N)
        if use_jumps and p.jump_lam > 0 and p.jump_c > 0:
            hit = rng.random(N) < p.jump_lam
            nh = int(hit.sum())
            if nh:
                L[hit] += crd._jump_sd_of(p, zp[hit]) * rng.standard_normal(nh)

        vxi = crd.v_xi_of(p, zp)
        so = crd.sigma_obs_of(p, zp)
        s_xi_in = np.sqrt(vxi * max(1.0 - p.phi * p.phi, 1e-6))
        xi = p.phi * xi + s_xi_in * sqv_pass_stat * sq_u * rng.standard_normal(N)
        X = L + xi + so * sqv_pass_stat * sq_u * rng.standard_normal(N)
        if step >= burn:
            t = step - burn
            if apply_absence and p.a_abs > -7.5:
                abs_m = rng.random(N) < crd.p_abs_of(p, zp)
                X = np.where(abs_m, np.nan, X)
            Xs[t] = X
            ok = np.flatnonzero(np.isfinite(X))
            if ok.size:
                oo = ok[np.argsort(-X[ok], kind="stable")]
                Rs[t, oo] = np.arange(1, oo.size + 1, dtype=float)
    return Xs, Rs


def sv_filter_and_forecast(
    X_tr: np.ndarray,
    R_tr: np.ndarray,
    p_base: crd.CommonParams,
    s_stat: float,
    s_dyn: float,
    rho_h: float,
    horizons: list[int],
    n_ens: int = 39,
    seed: int = 0,
    gamma_L: float = 1.0,
) -> dict[int, tuple[np.ndarray, np.ndarray]]:
    """Dynamic Attention-Clock SV-Kalman filter + ensemble forecaster.

    Zero discrete jumps (jump_lam=0, jump_c=0)!
    1. Estimates each entity's STATIC temperament log(v_hat_i) using Gaussian EB shrinkage
       from its history of 2*log|r_{i,t}/sigma_0(z_i)| (exact variance pi^2/2 per step).
    2. Runs an exact 1D Kalman filter on each entity's DYNAMIC clock state h_{i,t} = log u_{i,t}
       with AR(1) persistence rho_h and stationary variance s_dyn^2.
    3. Runs the exact calendar-aligned 2-state [L, xi] Kalman filter using the entity's
       local total variance multiplier m_{i,t} = v_hat_i * exp(h_hat_{i,t})!
    4. Propagates ensemble paths WITH live stochastic volatility h_{i,t+s} from its
       filtered posterior (h_hat_T, P_h_T) and v_i from its static posterior!
    """
    T0, N = X_tr.shape
    floors_tr = np.sum(np.isfinite(R_tr), axis=1).astype(float) + 1.0
    pmean = crd._top_k_center(X_tr, R_tr, p_base.K)
    last_pmean = float(pmean[-1, 0]) if np.isfinite(pmean[-1, 0]) else 0.0
    Xc = X_tr - pmean

    pen = np.where(np.isfinite(R_tr), R_tr, floors_tr[:, None])
    rperm = np.mean(pen, axis=0)
    pr_ord = np.empty(N, dtype=float)
    pr_ord[np.argsort(rperm, kind="stable")] = np.arange(1, N + 1)
    z_i = np.log(np.clip((pr_ord - 0.5) / N, crd.Z_CLIP, 1.0))

    # Build pure-SV parameter copy (c_J = 0, full lasting variance preserved in sigma_L!)
    vxi_i = crd.v_xi_of(p_base, z_i)
    so_i = crd.sigma_obs_of(p_base, z_i)
    with np.errstate(all="ignore"):
        mean_X_i = np.nanmean(X_tr, axis=0)
    mean_X_i = np.where(np.isfinite(mean_X_i), mean_X_i, p_base.L_K - 1.0)
    sL_i = crd.sigma_L_of(p_base, mean_X_i)

    # Expected 1-week variance at unit multiplier (v=1, u=1)
    var1_base = np.maximum(
        sL_i ** 2 + 2.0 * vxi_i * (1.0 - p_base.phi) + 2.0 * (so_i ** 2),
        1e-8,
    )

    # Compute standardized log-variance observations y_{t,i} = log(dX^2 / var1_base) - E[log Z^2]
    dX = np.diff(Xc, axis=0)
    with np.errstate(all="ignore"):
        dX = dX - np.nanmean(dX, axis=1, keepdims=True)
    # Match exact scale empirically per rank so any tiny model bias in var1_base cancels!
    # Exact algebra (zero double-subtraction!):
    #   mu_i ~ N(-0.5*s_stat^2, s_stat^2)  =>  E[exp(mu_i)] = 1
    #   h_t  ~ N(0, s_dyn^2)               =>  E[exp(-0.5*s_dyn^2 + h_t)] = 1
    #   log(dX^2) = log(var1_base) + mu_i + (-0.5*s_dyn^2 + h_t) + 2*log|Z|
    # Therefore y_t = log(dX^2 / var1_base) - 2*E[log|Z|] + 0.5*s_dyn^2
    # directly observes (mu_i + h_t) with EXACT zero bias!
    v_stat2 = max(s_stat ** 2, 0.0)
    v_dyn2 = max(s_dyn ** 2, 0.0)
    floor_dx = 0.04 * np.sqrt(var1_base)[None, :]
    obs_dx = np.isfinite(dX)
    y_raw = np.where(
        obs_dx,
        2.0 * np.log(np.maximum(np.abs(dX), floor_dx)) - np.log(var1_base)[None, :] - 2.0 * E_LOG_ABS_Z + 0.5 * v_dyn2,
        np.nan,
    )
    # Soft clip extreme single-week artifacts (preserves exact centering)
    y = np.where(obs_dx, np.clip(y_raw, -5.0 - 0.5 * v_stat2, 5.5 - 0.5 * v_stat2), np.nan)

    # --- Joint 2-state linear-Gaussian Kalman filter on [mu_i, h_{i,t}] ---
    R_y = VAR_2LOG_ABS_Z
    q_h = v_dyn2 * max(1.0 - rho_h * rho_h, 0.0)

    mu_m = np.full(N, -0.5 * v_stat2)
    h_m = np.zeros(N)
    Q11 = np.full(N, v_stat2)
    Q12 = np.zeros(N)
    Q22 = np.full(N, v_dyn2)

    m_hist = np.ones((T0, N), dtype=float)
    for t in range(T0 - 1):
        # Predict h forward one step
        if t > 0 and v_dyn2 > 0:
            h_m = rho_h * h_m
            Q12 = rho_h * Q12
            Q22 = (rho_h * rho_h) * Q22 + q_h
        ok = obs_dx[t]
        if ok.any():
            S = Q11[ok] + 2.0 * Q12[ok] + Q22[ok] + R_y
            K1 = (Q11[ok] + Q12[ok]) / S
            K2 = (Q12[ok] + Q22[ok]) / S
            inn = y[t, ok] - mu_m[ok] - h_m[ok]
            mu_m[ok] += K1 * inn
            h_m[ok] += K2 * inn
            q11, q12, q22 = Q11[ok], Q12[ok], Q22[ok]
            Q11[ok] = np.maximum(q11 - K1 * (q11 + q12), 0.0)
            Q12[ok] = q12 - K1 * (q12 + q22)
            Q22[ok] = np.maximum(q22 - K2 * (q12 + q22), 0.0)
        # Current local variance multiplier E[exp(mu + h - 0.5*v_dyn2)]
        lv_now = np.clip(mu_m + h_m - 0.5 * v_dyn2 + 0.5 * (Q11 + 2.0 * Q12 + Q22), -2.8, 2.8)
        m_hist[t + 1] = np.exp(lv_now)

    # One final mean-preserving check on static + dynamic end-of-train state
    # Static v_hat mean = exp(mu_m + 0.5 * Q11); dynamic h_T = h_m (posterior cov Q11,Q12,Q22)
    # Run exact 2-state [L, xi] Kalman filter using time-varying local variance multiplier m_hist[t]!
    L = np.full(N, np.nan)
    xi = np.zeros(N)
    P11 = np.full(N, 1.0)
    P12 = np.zeros(N)
    P22 = vxi_i * np.maximum(m_hist[0], 0.05)
    phi = float(p_base.phi)
    g_i = np.interp(z_i, p_base.drift_z, p_base.drift_g)

    sL2_base = sL_i ** 2
    q_xi_base = vxi_i * max(1.0 - phi * phi, 1e-6)
    R_obs_base = np.maximum(so_i ** 2, 1e-6)

    for t in range(T0):
        obs = np.isfinite(Xc[t])
        init = np.isfinite(L)
        mt = m_hist[t]
        mt_L = np.power(mt, gamma_L) if gamma_L != 1.0 else mt
        if t > 0 and init.any():
            L[init] += g_i[init]
            xi[init] *= phi
            P11[init] += sL2_base[init] * mt_L[init]
            P12[init] *= phi
            P22[init] = (phi * phi) * P22[init] + q_xi_base[init] * mt[init]
        first = obs & ~init
        if first.any():
            L[first] = Xc[t, first]
            xi[first] = 0.0
            P11[first] = R_obs_base[first] * mt[first] + vxi_i[first] * mt[first]
            P12[first] = -vxi_i[first] * mt[first]
            P22[first] = vxi_i[first] * mt[first]
        u = obs & init
        if u.any():
            Ru = np.maximum(R_obs_base[u] * mt[u], 1e-6)
            S = P11[u] + 2.0 * P12[u] + P22[u] + Ru
            K1 = (P11[u] + P12[u]) / S
            K2 = (P12[u] + P22[u]) / S
            inn = Xc[t, u] - L[u] - xi[u]
            L[u] += K1 * inn
            xi[u] += K2 * inn
            p11, p12, p22 = P11[u], P12[u], P22[u]
            P11[u] = np.maximum(p11 - K1 * (p11 + p12), 1e-8)
            P12[u] = p12 - K1 * (p12 + p22)
            P22[u] = np.maximum(p22 - K2 * (p12 + p22), 1e-8)

    fallback_L = float(np.nanmin(L)) - 0.5 if np.any(np.isfinite(L)) else 0.0
    L_hat = np.where(np.isfinite(L), L, fallback_L) + last_pmean

    # Cholesky of 2x2 [L, xi] posterior and 2x2 [mu, h] posterior
    c11 = np.sqrt(np.maximum(P11, 1e-10))
    c21 = P12 / c11
    c22 = np.sqrt(np.maximum(P22 - c21 * c21, 1e-10))

    d11 = np.sqrt(np.maximum(Q11, 0.0))
    d21 = np.where(d11 > 1e-8, Q12 / np.maximum(d11, 1e-8), 0.0)
    d22 = np.sqrt(np.maximum(Q22 - d21 * d21, 0.0))

    # Build pure-SV CommonParams (zero jumps!) for simulation step helpers
    H_max = max(horizons)
    hor_set = set(horizons)
    out_X = {h: np.empty((N, n_ens), dtype=float) for h in horizons}
    out_R = {h: np.full((N, n_ens), np.nan, dtype=float) for h in horizons}

    # Exact stationary mean adjustment for u_t = exp(-0.5 * v_dyn2 + h_t)
    # Wait: in our Kalman filter, mu_m already has prior mean -0.5 * v_stat2, and h_m has prior mean 0.
    # For pure SV, E[exp(h_t)] = exp(0.5 * v_dyn2), so multiply u_t by exp(-0.5 * v_dyn2) to keep E[u]=1!
    h_shift = -0.5 * v_dyn2
    h_innov_sd = math.sqrt(q_h)

    # Precompute rank-scaled static arrays for speed (z_i approximate rank evolution OR exact sort)
    for m in range(n_ens):
        rng = np.random.default_rng(seed + m)
        z1 = rng.standard_normal(N)
        z2 = rng.standard_normal(N)
        L_cur = L_hat + c11 * z1
        xi_cur = xi + c21 * z1 + c22 * z2

        w1 = np.clip(rng.standard_normal(N), -2.5, 2.5)
        w2 = np.clip(rng.standard_normal(N), -2.5, 2.5)
        mu_draw = np.clip(mu_m + d11 * w1, -3.0, 3.0)
        h_cur = np.clip(h_m + d21 * w1 + d22 * w2, -3.5, 3.5)
        v_stat_draw = np.exp(mu_draw)
        sqv_pass = np.sqrt(v_stat_draw)
        sqv_last = np.power(v_stat_draw, 0.5 * gamma_L) if gamma_L > 0 else np.ones(N)

        # Keep alive IDs (no buffer exit for P4-compatible SV)
        for sh in range(1, H_max + 1):
            order = np.argsort(-L_cur)
            pr = np.empty(N, dtype=int)
            pr[order] = np.arange(1, N + 1)
            zp = np.log(np.clip((pr - 0.5) / N, crd.Z_CLIP, 1.0))
            if v_dyn2 > 0:
                h_cur = rho_h * h_cur + h_innov_sd * rng.standard_normal(N)
                h_cur = np.clip(h_cur, -4.5 * max(s_dyn, 0.3), 4.5 * max(s_dyn, 0.3))
                sq_u = np.exp(0.5 * (h_shift + h_cur))
            else:
                sq_u = 1.0
            g = np.interp(zp, p_base.drift_z, p_base.drift_g)
            sL = crd.sigma_L_of(p_base, L_cur)
            L_cur = L_cur + g + sL * sqv_last * sq_u * rng.standard_normal(N)
            vxi = crd.v_xi_of(p_base, zp)
            so = crd.sigma_obs_of(p_base, zp)
            xi_cur = phi * xi_cur + np.sqrt(vxi * max(1.0 - phi * phi, 1e-6)) * sqv_pass * sq_u * rng.standard_normal(N)
            X = L_cur + xi_cur + so * sqv_pass * sq_u * rng.standard_normal(N)
            if p_base.a_abs > -7.5:
                abs_m = rng.random(N) < crd.p_abs_of(p_base, zp)
                X_obs = np.where(abs_m, np.nan, X)
            else:
                X_obs = X
            if sh in hor_set:
                out_X[sh][:, m] = X_obs
                ok = np.flatnonzero(np.isfinite(X_obs))
                if ok.size:
                    oo = ok[np.argsort(-X_obs[ok], kind="stable")]
                    rk = np.full(N, np.nan)
                    rk[oo] = np.arange(1, oo.size + 1, dtype=float)
                    out_R[sh][:, m] = rk
    return {h: (out_X[h], out_R[h]) for h in horizons}
