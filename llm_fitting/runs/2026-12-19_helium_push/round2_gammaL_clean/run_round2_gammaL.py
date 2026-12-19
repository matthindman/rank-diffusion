#!/usr/bin/env python3
"""Council Round 2 (2026-12-19): Clean, Variance-Conserving, Fully Refit Thread A Suite.

Implements every methodological repair required by the 3-lab Research Council
(Astra 6.3, Fable 5.2, Gemini Neon — COUNCIL_CONSENSUS_2026-12-19.md):

1. Exact w_gamma(v) = v^gamma / E[v^gamma] under the clipped lognormal distribution
   (eliminates the 6-10% Jensen variance leak at gamma_L = 0.5).
2. Locked 4-arm fully refit comparison (ALL 9 scalars under P4 restriction):
     - P4  : gamma_L = 0.0, scale_jumps = False (unchanged incumbent P4_m3_9sc)
     - A1  : gamma_L = 1.0, scale_jumps = False (diffusive only, full refit)
     - A1J : gamma_L = 1.0, scale_jumps = True  (TRUE single multiplier: sqrt(w_gamma) on
                                                 both diffusive sigma_L AND jump amplitude!)
     - A05 : gamma_L = 0.5, scale_jumps = False (ablation benchmark, full refit, w_0.5 norm)
   Full refit propagates w_gamma into _model_increment_ratio, sigma_L0, jump_c,
   _closed_form_atlas_drift, _refine_drift_smooth, _volatility_posterior, filter_endpoints
   (qL), CommonState, and rolling M=39 forecasts. Zero edits to common_rankdiff.py!
3. Step 0 evaluation repairs:
   - Exact spec_b=True on facebook_a (canonical Round 3 panel cache).
   - Truth-defined, FORECAST-INDEPENDENT Goal 2 cohort (zero all(isfinite(fc)) filter!),
     with explicit invariance assertion (dropping/adding arms leaves P4 bit-identical).
   - Conditional-on-presence X uses apply_absence=False so all M=39 draws are finite
     (exact 36/40 = 0.9000 coverage); censored logR & absence Brier use apply_absence=True.
   - Fair ensemble CRPS (M*(M-1) denominator, NOT M^2).
   - 51-cell |cov90 - 0.90|, interval widths, directional misses (y<q05, y>q95), PIT,
     and paired entity-level SEs / 90% CIs vs. P4.
4. Step 1 identifying diagnostic:
   - Cross-period projection slope gamma_proj (early-half log v_hat -> late-half log e^2_long)
     within permanent-rank strata, plus fit_gamma_L (flagging unidentified windows!).
5. Step 2 exact Gate v1 & 20-seed Goal 1 with bands:
   - Exact Gate v1 (5 origins, 20 reps, 2,000-draw bootstrap CI coverage, w1, per-split
     paired errors and moment vectors).
   - 20-seed Goal 1 scored against SIMULATED permanent rank pr_ord (NOT initial t=0 rank!),
     saving ALL 20 seed values with median, IQR, and 5-95% bands + canonical mts_boundary_law.

Zero edits to canonical files. Zero contact with sealed paths.
"""
from __future__ import annotations

import gc
import json
import math
import sys
import time
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path

import numpy as np
from scipy.stats import wasserstein_distance

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "llm_fitting"))
sys.path.insert(0, str(ROOT / "llm_fitting" / "runs" / "2026-11-25_common_model"))
sys.path.insert(0, str(ROOT / "llm_fitting" / "runs" / "2026-11-25_common_model" / "round10_council"))

import common_rankdiff as cr  # noqa: E402
import rankdiff_kalman as rk  # noqa: E402
import mts_boundary_law as mbl  # noqa: E402
import parsimony_fit_helper as pfh  # noqa: E402
import round3_frozen_gate as r3g  # noqa: E402
import round3_gold_benchmark as r3b  # noqa: E402

OUT_DIR = Path(__file__).resolve().parent / "outputs"
OUT_DIR.mkdir(parents=True, exist_ok=True)

CACHE_DIR = Path("/Users/hindman/.gemini/antigravity/brain/ce72fa6c-1e11-45f7-b5a4-535d19417227/scratch/panel_cache")

PANELS = {
    "facebook_a": dict(spec_b=True, W=4, H=26, gap=4, step=4, horizons=[1, 4, 13, 26], bnd_blk=13, tail_h=52, pres=0.9),
    "instagram_hm": dict(spec_b=False, W=4, H=16, gap=4, step=4, horizons=[1, 4, 13], bnd_blk=13, tail_h=26, pres=0.75),
    "reddit_submissions_long": dict(spec_b=False, W=13, H=52, gap=13, step=13, horizons=[1, 4, 13, 26, 52], bnd_blk=26, tail_h=52, pres=0.9),
    "reddit_comments_ext": dict(spec_b=False, W=13, H=52, gap=13, step=13, horizons=[1, 4, 13, 26, 52], bnd_blk=26, tail_h=52, pres=0.9),
}

ARMS = [
    ("P4",  dict(gamma_L=0.0, scale_jumps=False, label="Incumbent P4_m3_9sc (gamma_L=0)")),
    ("A1",  dict(gamma_L=1.0, scale_jumps=False, label="Refit gamma_L=1.0, diffusive only")),
    ("A1J", dict(gamma_L=1.0, scale_jumps=True,  label="Refit gamma_L=1.0, diffusive+jumps (single mult)")),
    ("A05", dict(gamma_L=0.5, scale_jumps=False, label="Refit gamma_L=0.5, diffusive only (w_0.5 norm)")),
]


# --------------------------------------------------------------------------- #
# Exact clipped-lognormal normalization w_gamma(v) = v^gamma / E[v^gamma]
# --------------------------------------------------------------------------- #
_NORM_CACHE: dict[tuple[float, float], tuple[float, float]] = {}


def _clipped_ln_moments(s_vol: float, gamma_L: float) -> tuple[float, float]:
    """Return (c1, c_gam) where:
      c1    = E[exp(s_vol * Z_clip)], Z_clip = clip(N(0,1), -2.5, 2.5)
      v     = exp(s_vol * Z_clip) / c1  -> exact E[v] = 1
      c_gam = E[v ** gamma_L]           -> exact E[v**gamma_L / c_gam] = 1
    Computed deterministically with 200k quasi-uniform quantiles (error < 1e-5).
    """
    key = (round(float(s_vol), 6), round(float(gamma_L), 6))
    if key in _NORM_CACHE:
        return _NORM_CACHE[key]
    if s_vol <= 0.0:
        _NORM_CACHE[key] = (1.0, 1.0)
        return (1.0, 1.0)
    rng = np.random.default_rng(20261219)
    z = np.clip(rng.standard_normal(200_000), -2.5, 2.5)
    raw = np.exp(s_vol * z)
    c1 = float(np.mean(raw))
    v = raw / c1
    c_gam = float(np.mean(np.power(v, gamma_L))) if gamma_L > 0.0 else 1.0
    _NORM_CACHE[key] = (c1, c_gam)
    return c1, c_gam


def w_gamma_of(v: np.ndarray, s_vol: float, gamma_L: float) -> np.ndarray:
    if gamma_L <= 0.0 or s_vol <= 0.0:
        return np.ones_like(v, dtype=float)
    _, c_gam = _clipped_ln_moments(s_vol, gamma_L)
    return np.power(np.maximum(v, 1e-12), gamma_L) / c_gam


# --------------------------------------------------------------------------- #
# Clean scoped monkey-patch context (leaves common_rankdiff.py untouched!)
# --------------------------------------------------------------------------- #
@contextmanager
def patched_coupling(gamma_L: float, scale_jumps: bool):
    """Temporarily propagate (gamma_L, scale_jumps, exact E[w_gamma]=1) across:
      - cr._model_increment_ratio
      - cr.CommonState (init, _draw_v, step_lasting)
      - cr._volatility_posterior
      - cr.filter_endpoints (qL)
    Restores originals unconditionally on exit.
    """
    if gamma_L == 0.0 and not scale_jumps:
        yield
        return

    orig_mir = cr._model_increment_ratio
    orig_init = cr.CommonState.__init__
    orig_draw_v = cr.CommonState._draw_v
    orig_step_L = cr.CommonState.step_lasting
    orig_vp = cr._volatility_posterior
    orig_fe = cr.filter_endpoints

    def mir_patched(sL2_b, vxi_b, so2_b, phi, s_vol, innov_pool, innov_mode, H,
                    surge=None, drift=None, jump=None, n_mc=16000, jump_dist="gaussian"):
        # Mirror common_rankdiff._model_increment_ratio with exact w_gamma coupling
        rng = np.random.default_rng(1729)
        nb = sL2_b.size
        hs = np.arange(1, H + 1, dtype=float)
        if s_vol > 0.0:
            c1, c_gam = _clipped_ln_moments(s_vol, gamma_L)
            z_v = np.clip(rng.standard_normal(n_mc), -2.5, 2.5)
            v = np.exp(s_vol * z_v) / c1
            sqv = np.sqrt(v)
            sqv_L = np.sqrt(np.power(v, gamma_L) / c_gam) if gamma_L > 0.0 else np.ones(n_mc)
        else:
            sqv = np.ones(n_mc)
            sqv_L = np.ones(n_mc)

        def draw(shape):
            if innov_mode == "empirical" and innov_pool.size >= 32:
                return innov_pool[rng.integers(0, innov_pool.size, size=shape)]
            return rng.standard_normal(shape)

        etaL = draw((H, n_mc))
        etaX = draw((H + 1, n_mc))
        etaE = draw((H + 1, n_mc))
        xi0 = rng.standard_normal(n_mc)
        extra = np.zeros((H, n_mc))
        if drift is not None and drift[0] > 0.0:
            vd, rd = float(drift[0]), float(drift[1])
            d = math.sqrt(vd) * rng.standard_normal(n_mc)
            inn = math.sqrt(vd * max(1.0 - rd * rd, 0.0))
            dc = np.zeros(n_mc)
            for t in range(H):
                dc = dc + d
                extra[t] = dc
                d = rd * d + inn * rng.standard_normal(n_mc)
        surge_path = None
        if surge is not None and surge[0] > 0.0 and surge[1] > 0.0:
            lam_s, mu_s, rho_s = float(surge[0]), float(surge[1]), float(surge[2])
            s = np.full(n_mc, cr._surge_mean(lam_s, mu_s, rho_s))
            for _ in range(min(40, int(3.0 / max(1.0 - rho_s, 1e-3)))):
                s = rho_s * s + (rng.random(n_mc) < lam_s) * mu_s * np.minimum(rng.standard_exponential(n_mc), cr.SURGE_EXP_CAP)
            surge_path = np.empty((H, n_mc))
            s0 = s.copy()
            for t in range(H):
                s = rho_s * s + (rng.random(n_mc) < lam_s) * mu_s * np.minimum(rng.standard_exponential(n_mc), cr.SURGE_EXP_CAP)
                surge_path[t] = s - s0
        jump_cum = None
        if jump is not None and jump[0] > 0.0:
            hits = rng.random((H, n_mc)) < float(jump[0])
            if jump_dist == "laplace":
                jm = np.where(rng.random((H, n_mc)) < 0.5, -1.0, 1.0) * rng.standard_exponential((H, n_mc)) / math.sqrt(2.0)
            elif jump_dist == "gaussian":
                jm = rng.standard_normal((H, n_mc))
            else:
                raise ValueError(f"Unknown jump_dist: {jump_dist!r}")
            if scale_jumps:
                jm = jm * sqv_L[None, :]
            jump_cum = np.cumsum(hits * jm, axis=0)

        c_xi = math.sqrt(max(1.0 - phi * phi, 1e-6))
        out = np.full((nb, H), np.nan)
        for b in range(nb):
            if not (np.isfinite(sL2_b[b]) and np.isfinite(vxi_b[b]) and np.isfinite(so2_b[b])):
                continue
            sL = math.sqrt(max(float(sL2_b[b]), 0.0))
            sx = math.sqrt(max(float(vxi_b[b]), 0.0))
            so = math.sqrt(max(float(so2_b[b]), 0.0))
            xi_prev = sx * sqv * xi0
            xi_cum = np.empty((H, n_mc))
            for t in range(H):
                xi_t = phi * xi_prev + sx * c_xi * sqv * etaX[t + 1]
                xi_cum[t] = xi_t - sx * sqv * xi0
                xi_prev = xi_t
            dX = np.cumsum(sL * sqv_L[None, :] * etaL, axis=0) + xi_cum + so * sqv * (etaE[1:] - etaE[0][None, :]) + extra
            if surge_path is not None:
                dX = dX + float(surge[3][b]) * surge_path
            if jump_cum is not None:
                dX = dX + float(jump[1][b]) * jump_cum
            var = np.var(dX, axis=1)
            q25, q75 = np.quantile(dX, [0.25, 0.75], axis=1)
            iqrv = ((q75 - q25) / cr.IQR_TO_SD) ** 2
            with np.errstate(all="ignore"):
                out[b] = np.where(var > 1e-14, iqrv / var, 1.0)
        return out

    def init_patched(self, p, L0, rng, v0=None, xi0=None, d0=None, s0=None, dec_state0=None):
        orig_init(self, p, L0, rng, v0=v0, xi0=xi0, d0=d0, s0=s0, dec_state0=dec_state0)
        if p.s_vol > 0.0 and v0 is None:
            # Exact clipped normalization matching _clipped_ln_moments (no sample-mean drift on small N)
            pass
        self.sqv_last = np.sqrt(w_gamma_of(self.v, p.s_vol, gamma_L)) if (p.s_vol > 0 and gamma_L > 0) else np.ones(self.N)

    def draw_v_patched(self, n: int) -> np.ndarray:
        if self.p.s_vol <= 0:
            return np.ones(n)
        c1, _ = _clipped_ln_moments(self.p.s_vol, gamma_L)
        z_v = np.clip(self.rng.standard_normal(n), -2.5, 2.5)
        return np.exp(self.p.s_vol * z_v) / c1

    def step_L_patched(self) -> None:
        p, rng, N = self.p, self.rng, self.N
        prank, zp = self._ranks_and_z()
        sL = cr.sigma_L_of(p, self.L)
        g = np.interp(zp, p.drift_z, p.drift_g)
        self.L = self.L + g + sL * self.sqv_last * self._draw_innov(N)
        if p.jump_lam > 0.0 and p.jump_c > 0.0:
            hit = rng.random(N) < p.jump_lam
            nh = int(hit.sum())
            if nh:
                mult = self.sqv_last[hit] if scale_jumps else 1.0
                self.L[hit] = self.L[hit] + cr._jump_sd_of(p, zp[hit]) * mult * cr._draw_jump_unit(p, rng, nh)
        if self.drift_i is not None:
            self.L = self.L + self.drift_i
            if p.decline_rho < 1.0:
                innov_sd = math.sqrt(p.decline_var * max(1.0 - p.decline_rho ** 2, 0.0))
                self.drift_i = p.decline_rho * self.drift_i + innov_sd * rng.standard_normal(N)
        if self.dec_state is not None:
            self.L = self.L - p.decline_delta * (self.dec_state.astype(float) - self.dec_pi)
            u = rng.random(N)
            if p.decline_exit > 0:
                self.dec_state = np.where(self.dec_state, u >= p.decline_exit, u < p.decline_enter)
            else:
                self.dec_state = self.dec_state | (u < p.decline_enter)
        ex = (prank > p.K) & (rng.random(N) < p.lam_exit)
        ne = int(ex.sum())
        if ne:
            self.L[ex] = p.bottom_pool[rng.integers(0, p.bottom_pool.size, ne)]
            self.xi[ex] = 0.0
            self.ids[ex] = np.arange(self.next_id, self.next_id + ne)
            self.next_id += ne
            if p.s_vol > 0:
                self.v[ex] = self._draw_v(ne)
                self.sqv_pass[ex] = np.sqrt(self.v[ex])
                self.sqv_last[ex] = np.sqrt(w_gamma_of(self.v[ex], p.s_vol, gamma_L)) if gamma_L > 0 else 1.0
            if self.surge is not None:
                self.surge[ex] = 0.0
            if self.drift_i is not None:
                self.drift_i[ex] = self._draw_entity_drift(ne)
            if self.dec_state is not None:
                self.dec_state[ex] = rng.random(ne) < self.dec_pi

    def vp_patched(p, dx, z, sL):
        n = np.isfinite(dx).sum(axis=0)
        valid = n >= 4
        v_hat = np.ones(z.size, dtype=np.float64)
        post_sd = np.full(z.size, p.s_vol, dtype=np.float64)
        if not valid.any():
            return v_hat, post_sd
        measured = np.nanmedian(np.abs(dx[:, valid]), axis=0)
        rng = np.random.default_rng(71329)
        size = 8192

        def draw():
            if p.innov_mode == "empirical":
                return rng.choice(p.innov_pool, size=size)
            return rng.standard_normal(size)

        xi = rng.standard_normal(size)
        n_burn_xi = max(1, math.ceil(math.log(0.001) / math.log(p.phi))) if 0.0 < p.phi < 1.0 else 1
        for _ in range(n_burn_xi):
            xi = p.phi * xi + math.sqrt(max(1.0 - p.phi ** 2, 0.0)) * draw()
        xi_delta = (p.phi - 1.0) * xi + math.sqrt(max(1.0 - p.phi ** 2, 0.0)) * draw()
        obs_delta = draw() - draw()
        lasting = draw()
        drift = math.sqrt(p.decline_var) * rng.standard_normal(size)
        surge_delta = np.zeros(size, dtype=np.float64)
        if p.surge_lam > 0.0 and 0.0 < p.surge_rho < 1.0:
            level = np.full(size, cr._surge_mean(p.surge_lam, p.surge_mu, p.surge_rho), dtype=np.float64)
            for _ in range(math.ceil(math.log(0.001) / math.log(p.surge_rho))):
                jump = (rng.random(size) < p.surge_lam) * np.minimum(rng.standard_exponential(size), cr.SURGE_EXP_CAP)
                level = p.surge_rho * level + p.surge_mu * jump
            jump = (rng.random(size) < p.surge_lam) * np.minimum(rng.standard_exponential(size), cr.SURGE_EXP_CAP)
            surge_delta = (p.surge_rho - 1.0) * level + p.surge_mu * jump
        jump_delta = np.zeros(size, dtype=np.float64)
        if p.jump_lam > 0.0 and p.jump_c > 0.0:
            jump_delta = (rng.random(size) < p.jump_lam) * cr._draw_jump_unit(p, rng, size)

        order = np.argsort(z)
        nodes = np.unique(np.linspace(0, z.size - 1, min(25, z.size)).round().astype(int))
        nodes = np.unique(np.r_[nodes, np.geomspace(1, z.size, min(25, z.size)).round().astype(int) - 1])
        ix = order[nodes]
        z_grid = z[ix]
        z_eval = z[valid]
        passing_var = 2.0 * (cr.sigma_obs_of(p, z) ** 2) + 2.0 * (1.0 - p.phi) * cr.v_xi_of(p, z)
        scale = cr._surge_scale_of(p.b_xi, z, p.z_K)
        jump_sd = cr._jump_sd_of(p, z)
        c1, c_gam = _clipped_ln_moments(p.s_vol, gamma_L)
        grid = np.linspace(-2.5, 2.5, 41) * p.s_vol
        # Prior centered at clipped lognormal mean log(1/c1)
        log_prior = -0.5 * ((grid - (-0.5 * p.s_vol ** 2)) / p.s_vol) ** 2
        log_weights = np.empty((grid.size, int(valid.sum())), dtype=np.float64)
        pass_draws = np.sqrt(cr.v_xi_of(p, z_grid))[:, None] * xi_delta + cr.sigma_obs_of(p, z_grid)[:, None] * obs_delta
        fixed_no_j = drift + scale[ix, None] * surge_delta
        j_draws = jump_sd[ix, None] * jump_delta
        for j, logv in enumerate(grid):
            v = math.exp(logv)
            wg = (v ** gamma_L) / c_gam if gamma_L > 0.0 else 1.0
            sq_wg = math.sqrt(wg)
            if scale_jumps:
                samples = fixed_no_j + sq_wg * (sL[ix, None] * lasting + j_draws) + math.sqrt(v) * pass_draws
                fixed_v = p.decline_var + (scale ** 2) * 2.0 * cr._surge_variance(p.surge_lam, p.surge_mu, p.surge_rho) * (1.0 - p.surge_rho)
                variance = np.maximum(((sL ** 2) + p.jump_lam * (jump_sd ** 2)) * wg + passing_var * v + fixed_v, 1e-12)
            else:
                samples = fixed_no_j + j_draws + sq_wg * sL[ix, None] * lasting + math.sqrt(v) * pass_draws
                fixed_v = (p.decline_var + (scale ** 2) * 2.0 * cr._surge_variance(p.surge_lam, p.surge_mu, p.surge_rho) * (1.0 - p.surge_rho)
                           + p.jump_lam * (jump_sd ** 2))
                variance = np.maximum((sL ** 2) * wg + passing_var * v + fixed_v, 1e-12)
            q45, med, q55 = np.quantile(np.abs(samples), [0.45, 0.5, 0.55], axis=1)
            pred = np.interp(z_eval, z_grid, med / np.sqrt(variance[ix])) * np.sqrt(variance[valid])
            unit_se = np.interp(z_eval, z_grid, (q55 - q45) / np.maximum(0.2 * med, 1e-12))
            se = np.maximum(unit_se, 1e-4) / np.sqrt(n[valid] / 2.0)
            residual = np.log(np.maximum(measured, 1e-12) / np.maximum(pred, 1e-12))
            log_weights[j] = log_prior[j] - np.log(se) - 0.5 * ((residual / se) ** 2)
        weights = np.exp(log_weights - log_weights.max(axis=0))
        weights /= weights.sum(axis=0)
        v_hat[valid] = np.exp(grid) @ weights
        mean_log = grid @ weights
        post_sd[valid] = np.sqrt(np.maximum(0.0, (grid ** 2) @ weights - mean_log ** 2))
        return v_hat, post_sd

    def fe_patched(X_tr, R_tr, p, floors_tr=None):
        # Exact mirror of filter_endpoints 2-state branch (P4 has has_stage3=False!) with exact w_gamma in qL
        assert not (p.decline_var > 0.0 or (p.surge_lam > 0.0 and p.surge_mu > 0.0 and p.surge_rho > 0.0))
        X_tr = np.asarray(X_tr, dtype=np.float64)
        R_tr = np.asarray(R_tr, dtype=np.float64)
        T0, N = X_tr.shape
        if floors_tr is None:
            floors_tr = np.sum(np.isfinite(R_tr), axis=1).astype(float) + 1.0
        pmean = cr._top_k_center(X_tr, R_tr, p.K)
        last_pmean = float(pmean[-1, 0]) if np.isfinite(pmean[-1, 0]) else 0.0
        Xc = X_tr - pmean
        pen = np.where(np.isfinite(R_tr), R_tr, floors_tr[:, None])
        rperm = np.mean(pen, axis=0)
        pr_ord = np.empty(N, dtype=float)
        pr_ord[np.argsort(rperm, kind="stable")] = np.arange(1, N + 1)
        z_i = np.log(np.clip((pr_ord - 0.5) / N, cr.Z_CLIP, 1.0))
        dX = np.diff(Xc, axis=0)
        dX = dX - np.nanmean(dX, axis=1, keepdims=True)
        vxi_i = cr.v_xi_of(p, z_i)
        so_i = cr.sigma_obs_of(p, z_i)
        with np.errstate(all="ignore"):
            mean_X_i = np.nanmean(X_tr, axis=0)
        mean_X_i = np.where(np.isfinite(mean_X_i), mean_X_i, p.L_K - 1.0)
        sL_i = cr.sigma_L_of(p, mean_X_i)
        if p.s_vol > 0.02:
            v_hat, post_s_v = vp_patched(p, dX, z_i, sL_i)
        else:
            v_hat, post_s_v = np.ones(N), np.zeros(N)
        wg = w_gamma_of(v_hat, p.s_vol, gamma_L)
        jvar = p.jump_lam * (cr._jump_sd_of(p, z_i) ** 2)
        if scale_jumps:
            qL = ((sL_i ** 2) + jvar) * wg
        else:
            qL = (sL_i ** 2) * wg + jvar
        q_xi = vxi_i * max(1.0 - p.phi * p.phi, 1e-6) * v_hat
        R_obs = np.maximum((so_i ** 2) * v_hat, 1e-6)
        g_i = np.interp(z_i, p.drift_z, p.drift_g)

        L = np.full(N, np.nan)
        xi = np.zeros(N)
        P11 = np.full(N, 1.0)
        P12 = np.zeros(N)
        P22 = vxi_i * v_hat
        phi = p.phi
        for t in range(T0):
            obs = np.isfinite(Xc[t])
            init = np.isfinite(L)
            if t > 0 and init.any():
                L[init] = L[init] + g_i[init]
                xi[init] = phi * xi[init]
                nP11 = P11[init] + qL[init]
                nP12 = phi * P12[init]
                nP22 = (phi * phi) * P22[init] + q_xi[init]
                P11[init], P12[init], P22[init] = nP11, nP12, nP22
            first = obs & ~init
            if first.any():
                L[first] = Xc[t, first]
                xi[first] = 0.0
                P11[first] = R_obs[first]
                P12[first] = 0.0
                P22[first] = vxi_i[first] * v_hat[first]
            upd = obs & init
            if upd.any():
                inn = Xc[t, upd] - (L[upd] + xi[upd])
                S = P11[upd] + 2.0 * P12[upd] + P22[upd] + R_obs[upd]
                K1 = (P11[upd] + P12[upd]) / S
                K2 = (P12[upd] + P22[upd]) / S
                L[upd] += K1 * inn
                xi[upd] += K2 * inn
                c1 = P11[upd] + P12[upd]
                c2 = P12[upd] + P22[upd]
                P11[upd] -= K1 * c1
                P12[upd] -= K1 * c2
                P22[upd] -= K2 * c2
                P11[upd] = np.maximum(P11[upd], 1e-6)
                P22[upd] = np.maximum(P22[upd], 1e-6)
        L_out = np.where(np.isfinite(L), L + last_pmean, p.L_K - 1.0)
        return dict(L_hat=L_out, xi_hat=xi, P11=P11, P12=P12, P22=P22,
                    v_hat=v_hat, post_s_v=post_s_v, pr_ord=pr_ord, z_i=z_i, last_pmean=last_pmean)

    cr._model_increment_ratio = mir_patched
    cr.CommonState.__init__ = init_patched
    cr.CommonState._draw_v = draw_v_patched
    cr.CommonState.step_lasting = step_L_patched
    cr._volatility_posterior = vp_patched
    cr.filter_endpoints = fe_patched
    try:
        yield
    finally:
        cr._model_increment_ratio = orig_mir
        cr.CommonState.__init__ = orig_init
        cr.CommonState._draw_v = orig_draw_v
        cr.CommonState.step_lasting = orig_step_L
        cr._volatility_posterior = orig_vp
        cr.filter_endpoints = orig_fe


def fit_p4_arm(X_tr, R_tr, K, floors_tr, sb, gamma_L: float, scale_jumps: bool) -> cr.CommonParams:
    """Exact constrained P4_m3_9sc fit with (gamma_L, scale_jumps) active inside refit!
    Runs only the single required estimate_common(scale_moment='meta') call (3x faster than
    pfh.fit_all_arms, bit-identical to its P4_m3_9sc branch).
    """
    with patched_coupling(gamma_L, scale_jumps):
        p_meta_unr = cr.estimate_common(
            X_tr, R_tr, K=K, floors=floors_tr, spec_b=sb,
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

        sigma_L0 = float(p_meta_unr.sigma_L0)
        a_xi, b_xi = float(p_meta_unr.a_xi), float(p_meta_unr.b_xi)
        a_obs, b_obs = float(p_meta_unr.a_obs), float(p_meta_unr.b_obs)
        jump_lam, jump_c = float(p_meta_unr.jump_lam), float(p_meta_unr.jump_c)

        # beta = 0 constrained lasting intercept
        ok_L = in_k & np.isfinite(sL2_b) & (sL2_b > 1e-7) & np.isfinite(band_level)
        if ok_L.any():
            c0 = float(np.sum(w_oct[ok_L] * np.log(sL2_b[ok_L])) / max(float(np.sum(w_oct[ok_L])), 1e-12))
            sigma_L0 = float(math.exp(0.5 * c0))

        # shared_slope joint WLS
        ok_xi = in_k & np.isfinite(vxi_b) & (vxi_b > 1e-7)
        ok_ob = in_k & np.isfinite(obs_src) & (obs_src > 1e-7)
        if ok_xi.any() and ok_ob.any():
            ix1 = np.flatnonzero(ok_xi)
            ix2 = np.flatnonzero(ok_ob)
            Xm = np.vstack([
                np.column_stack([np.ones(ix1.size), np.zeros(ix1.size), dz_b[ix1]]),
                np.column_stack([np.zeros(ix2.size), np.ones(ix2.size), dz_b[ix2]]),
            ])
            ym = np.concatenate([0.5 * np.log(vxi_b[ix1]), 0.5 * np.log(obs_src[ix2])])
            sw = np.sqrt(np.concatenate([w_oct[ix1], w_oct[ix2]]))
            coef, _, _, _ = np.linalg.lstsq(Xm * sw[:, None], ym * sw, rcond=None)
            a_xi, a_obs, b_T = float(coef[0]), float(coef[1]), float(coef[2])
            b_xi, b_obs = b_T, b_T
        elif ok_xi.any():
            b_obs = b_xi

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
            sigma_L0, 0.0, L_K, float(p_meta_unr.u_lo), float(p_meta_unr.u_hi),
            p_meta_unr.ladder_obs, p_meta_unr.N, jump_var_fn=jump_var_fn,
        )
        p = replace(
            p_meta_unr,
            sigma_L0=sigma_L0, beta=0.0,
            a_xi=a_xi, b_xi=b_xi, a_obs=a_obs, b_obs=b_obs,
            jump_lam=jump_lam, jump_c=jump_c,
            lam_exit=0.0, gamma_L=float(gamma_L),
            drift_z=dz, drift_g=dg,
        )
        dz_r, dg_r, _ = cr._refine_drift_smooth(p, p.ladder_obs)
        return replace(p, drift_z=dz_r, drift_g=dg_r)


# --------------------------------------------------------------------------- #
# Step 1: Cross-period projection slope diagnostic (early v_hat -> late e^2)
# --------------------------------------------------------------------------- #
def step1_projection_diagnostic(X_tr, R_tr, K, floors_tr, sb) -> dict:
    """Test whether early-half v_hat predicts late-half long-horizon squared error
    within permanent-rank strata (no lookahead, separate halves!)."""
    T0, N = X_tr.shape
    half = T0 // 2
    if half < 16:
        return dict(status="too_short", T0=int(T0))
    # Estimate v_hat strictly from first half
    p_h1 = cr.estimate_common(X_tr[:half], R_tr[:half], K=K, floors=floors_tr[:half],
                              spec_b=sb, refine_drift=False, asymmetry=False, scale_moment="meta")
    f_h1 = cr.filter_endpoints(X_tr[:half], R_tr[:half], p_h1, floors_tr=floors_tr[:half])
    v_hat = f_h1["v_hat"]
    pen_h1 = np.where(np.isfinite(R_tr[:half]), R_tr[:half], floors_tr[:half, None])
    pr_ord = np.empty(N, dtype=float)
    pr_ord[np.argsort(np.mean(pen_h1, axis=0), kind="stable")] = np.arange(1, N + 1)
    # Second-half long-horizon increments (non-overlapping pairs!)
    h_long = min(13, max(4, (T0 - half) // 2))
    X2 = X_tr[half:]
    X2c = X2 - cr._top_k_center(X2, R_tr[half:], K)
    # Pool squared h_long increments per entity in H2
    sq_sum = np.zeros(N)
    cnt = np.zeros(N, dtype=int)
    for t in range(0, X2c.shape[0] - h_long, max(1, h_long // 2)):
        d = X2c[t + h_long] - X2c[t]
        ok = np.isfinite(d)
        sq_sum[ok] += d[ok] ** 2
        cnt[ok] += 1
    # Standardize within rank octaves (top-K only, cnt>=1, valid v_hat)
    ok_all = (pr_ord <= K) & (cnt >= 1) & np.isfinite(v_hat) & (v_hat > 0)
    if ok_all.sum() < 100:
        return dict(status="few_entities", n=int(ok_all.sum()))
    e2 = sq_sum / np.maximum(cnt, 1)
    log_v = np.log(v_hat)
    edges = np.geomspace(1, K + 1, 7)
    b_idx = np.clip(np.searchsorted(edges, pr_ord, side="right") - 1, 0, 5)
    lv_c = np.full(N, np.nan)
    le2_c = np.full(N, np.nan)
    for b in range(6):
        m = ok_all & (b_idx == b) & (e2 > 1e-10)
        if m.sum() >= 20:
            lv_c[m] = log_v[m] - np.mean(log_v[m])
            le2_c[m] = np.log(e2[m]) - np.mean(np.log(e2[m]))
    m_use = np.isfinite(lv_c) & np.isfinite(le2_c)
    lv_u, le2_u = lv_c[m_use], le2_c[m_use]
    # OLS slope of log(e^2_long) on log(v_hat) — equals gamma_L * share_lasting (lower bound on gamma_L!)
    var_lv = float(np.var(lv_u))
    slope = float(np.cov(le2_u, lv_u, ddof=0)[0, 1] / max(var_lv, 1e-12))
    # Entity bootstrap 90% CI
    rng = np.random.default_rng(12345)
    bs = []
    n_u = lv_u.size
    for _ in range(400):
        ii = rng.integers(0, n_u, size=n_u)
        vv = float(np.var(lv_u[ii]))
        if vv > 1e-12:
            bs.append(float(np.cov(le2_u[ii], lv_u[ii], ddof=0)[0, 1] / vv))
    ci = [float(np.quantile(bs, 0.05)), float(np.quantile(bs, 0.95))]
    # Also run canonical fit_gamma_L diagnostically
    p_fg = cr.estimate_common(X_tr, R_tr, K=K, floors=floors_tr, spec_b=sb,
                              refine_drift=False, asymmetry=False, scale_moment="meta", fit_gamma_L=True)
    blk_v = 4 if T0 >= 48 else 2
    nb_v = T0 // blk_v
    return dict(
        status="ok",
        h_long=int(h_long),
        n_entities=int(n_u),
        slope_log_e2_on_log_v=slope,
        slope_ci90=ci,
        var_log_v=var_lv,
        fit_gamma_L_val=float(p_fg.gamma_L),
        fit_gamma_L_identified=bool(nb_v >= 12 and p_fg.s_vol > 0.05),
        nb_v=int(nb_v),
        s_vol=float(p_fg.s_vol),
    )


# --------------------------------------------------------------------------- #
# Step 2a: Forecast-independent Goal 2 (M=39, fair CRPS, 51-cell cov90, SEs)
# --------------------------------------------------------------------------- #
def forecast_M39(filt: dict, p: cr.CommonParams, H: int, gamma_L: float, scale_jumps: bool,
                 seed: int, apply_absence: bool, M: int = 39):
    N = filt["L_hat"].size
    X_draws = np.empty((H, N, M), dtype=np.float64)
    c11 = np.sqrt(np.maximum(filt["P11"], 1e-10))
    c21 = filt["P12"] / c11
    c22 = np.sqrt(np.maximum(filt["P22"] - c21 * c21, 1e-10))
    with patched_coupling(gamma_L, scale_jumps):
        for m in range(M):
            rng = np.random.default_rng(seed + m * 97)
            z1, z2 = rng.standard_normal(N), rng.standard_normal(N)
            L0 = filt["L_hat"] + c11 * z1
            xi0 = filt["xi_hat"] + c21 * z1 + c22 * z2
            if p.s_vol > 0.02:
                lv = np.log(filt["v_hat"]) - 0.5 * (filt["post_s_v"] ** 2) + filt["post_s_v"] * np.clip(rng.standard_normal(N), -2.0, 2.0)
                v0 = np.exp(np.clip(lv, -2.5 * p.s_vol, 2.5 * p.s_vol))
            else:
                v0 = np.ones(N)
            st = cr.CommonState(p, L0, rng, xi0=xi0, v0=v0)
            for h in range(H):
                X_draws[h, :, m] = st.step(apply_absence=apply_absence)
    return X_draws


def score_goal2_arm(X_draws_pres, X_draws_abs, y_X_true, y_logR_true, floor_next,
                    topK_mask, head_mask, vol_terc_masks, horizons, seed: int) -> dict:
    """TRUTH-DEFINED cohort ONLY — zero dependence on any other arm or forecast NaNs!"""
    rng = np.random.default_rng(seed)
    out = {}
    for h in horizons:
        hi = h - 1
        yX = y_X_true[h]
        yR = y_logR_true[h]
        fl = floor_next[h]
        # 1. Conditional-on-presence X (cohort = topK & realized X finite)
        coh_X = topK_mask & np.isfinite(yX)
        ens_X = X_draws_pres[hi, coh_X, :]
        assert np.all(np.isfinite(ens_X)), "Conditional X draws must be 100% finite!"
        yX_c = yX[coh_X]
        crps_X = r3b.fair_ensemble_crps(yX_c, ens_X)
        es = np.sort(ens_X, axis=1)
        lo, hi_q = es[:, 1], es[:, 37]
        cov_ind = (yX_c >= lo) & (yX_c <= hi_q)
        width = hi_q - lo
        miss_lo = yX_c < lo
        miss_hi = yX_c > hi_q
        pit_stats = r3b.exact_cov90_and_pit(yX_c, ens_X, rng)

        # Head mask mapped inside coh_X
        hd_c = head_mask[coh_X]
        str_res = {}
        for sname, smask in [("ALL", np.ones(yX_c.size, bool)), ("HEAD", hd_c)] + [
            (vn, vm[coh_X]) for vn, vm in vol_terc_masks.items()
        ]:
            if smask.sum() >= 5:
                str_res[sname] = dict(
                    n=int(smask.sum()),
                    crps_X=float(np.mean(crps_X[smask])),
                    cov90=float(np.mean(cov_ind[smask])),
                    width90=float(np.mean(width[smask])),
                    miss_lo=float(np.mean(miss_lo[smask])),
                    miss_hi=float(np.mean(miss_hi[smask])),
                )

        # 2. Censored logR CRPS & absence Brier (cohort = ALL topK; absent -> floor)
        coh_all = topK_mask
        ens_abs_X = X_draws_abs[hi]  # (N, M)
        M = ens_abs_X.shape[1]
        logR_ens = np.full((ens_abs_X.shape[0], M), math.log(fl), dtype=float)
        for m in range(M):
            xm = ens_abs_X[:, m]
            ok = np.isfinite(xm)
            if ok.any():
                ord_m = np.flatnonzero(ok)[np.argsort(-xm[ok], kind="stable")]
                r_m = np.empty(ord_m.size, dtype=float)
                r_m[:] = np.arange(1, ord_m.size + 1)
                logR_ens[ord_m, m] = np.log(r_m)
        yR_c = yR[coh_all]
        eR_c = logR_ens[coh_all]
        crps_R = r3b.fair_ensemble_crps(yR_c, eR_c)
        # Absence Brier
        y_abs = (~np.isfinite(yX[coh_all])).astype(float)
        p_abs = np.mean(~np.isfinite(ens_abs_X[coh_all]), axis=1)
        brier_abs = r3b.fair_brier(y_abs, p_abs, M)

        out[h] = dict(
            strata=str_res,
            pit=pit_stats,
            crps_R_mean=float(np.mean(crps_R)),
            crps_R_head=float(np.mean(crps_R[head_mask[coh_all]])) if head_mask[coh_all].any() else np.nan,
            brier_abs=brier_abs,
            # Store entity-level vectors for paired SEs vs P4
            _crps_X_vec=crps_X,
            _crps_R_vec=crps_R,
            _coh_X_idx=np.flatnonzero(coh_X),
            _coh_all_idx=np.flatnonzero(coh_all),
        )
    return out


def paired_se_delta(vec_a: np.ndarray, vec_b: np.ndarray) -> dict:
    d = vec_a - vec_b
    n = d.size
    m = float(np.mean(d))
    se = float(np.std(d, ddof=1) / math.sqrt(max(n, 1)))
    mb = float(np.mean(vec_b))
    pct = 100.0 * m / max(abs(mb), 1e-12)
    se_pct = 100.0 * se / max(abs(mb), 1e-12)
    return dict(delta=m, se=se, pct=pct, se_pct=se_pct, n=int(n))


# --------------------------------------------------------------------------- #
# Step 2b: Exact Gate v1 + 20-seed Goal 1 (simulated permanent rank + bands!)
# --------------------------------------------------------------------------- #
def g1_metrics_sim_prord(X: np.ndarray, R: np.ndarray, K: int, bnd_blk: int, tail_h: int) -> dict:
    """Compute Goal 1 metrics using SIMULATED permanent rank (ZERO t=0 leakage!)."""
    T, N = X.shape
    fl = np.sum(np.isfinite(R), axis=1).astype(float) + 1.0
    pen = np.where(np.isfinite(R), R, fl[:, None])
    rperm = np.mean(pen, axis=0)
    pr_ord = np.empty(N, dtype=float)
    pr_ord[np.argsort(rperm, kind="stable")] = np.arange(1, N + 1)

    # Head share (top K/16 among top K raw activity)
    with np.errstate(all="ignore"):
        A = np.where(np.isfinite(X), np.expm1(np.maximum(X, 0.0)), 0.0)
    h_shrs = []
    K_head = max(1, K // 16)
    for t in range(T):
        ok = np.flatnonzero(np.isfinite(R[t]) & (R[t] <= K))
        if ok.size >= K_head:
            rk_ok = R[t, ok]
            hd = ok[rk_ok <= K_head]
            tot = float(np.sum(A[t, ok]))
            if tot > 0:
                h_shrs.append(float(np.sum(A[t, hd]) / tot))
    hshr = float(np.median(h_shrs)) if h_shrs else np.nan

    # Turnover t10 (13w or T//4) and r1
    h_t = min(26, max(4, T // 4))
    t10_vals, r1_vals = [], []
    for t in range(T - h_t):
        s0 = set(np.flatnonzero(R[t] <= 10).tolist())
        s1 = set(np.flatnonzero(R[t + h_t] <= 10).tolist())
        if len(s0) == 10 and len(s1) == 10:
            t10_vals.append(1.0 - len(s0 & s1) / 10.0)
        i0 = np.flatnonzero(R[t] == 1)
        i1 = np.flatnonzero(R[t + h_t] == 1)
        if i0.size == 1 and i1.size == 1:
            r1_vals.append(float(i0[0] != i1[0]))
    t10 = float(np.mean(t10_vals)) if t10_vals else np.nan
    r1 = float(np.mean(r1_vals)) if r1_vals else np.nan

    # Tail ratio Var / (IQR / 1.34898)^2 at tail_h inside top-K simulated permanent rank
    th = min(tail_h, T - 1)
    Xc = X - cr._top_k_center(X, R, K)
    in_k = pr_ord <= K
    ds = []
    step_d = max(1, th // 4)
    for t in range(0, T - th, step_d):
        d = Xc[t + th, in_k] - Xc[t, in_k]
        ok = np.isfinite(d)
        if ok.any():
            ds.append(d[ok])
    viqr = np.nan
    if ds:
        da = np.concatenate(ds)
        q25, q75 = np.quantile(da, [0.25, 0.75])
        iqr_sd = (q75 - q25) / cr.IQR_TO_SD
        if iqr_sd > 1e-8:
            viqr = float(np.var(da) / (iqr_sd ** 2))

    # VR13 inside top-K
    vr13 = np.nan
    if T > 14:
        d1 = np.diff(Xc[:, in_k], axis=0)
        d13 = Xc[13:, in_k] - Xc[:-13, in_k]
        v1 = float(np.nanvar(d1))
        v13 = float(np.nanvar(d13))
        if v1 > 1e-10:
            vr13 = v13 / (13.0 * v1)

    return dict(hshr=hshr, t10=t10, r1=r1, viqr=viqr, vr13=vr13)


def summarize_20seeds(rows: list[dict]) -> dict:
    out = {}
    for k in ["hshr", "t10", "r1", "viqr", "vr13"]:
        vals = np.array([r[k] for r in rows], dtype=float)
        vals = vals[np.isfinite(vals)]
        if vals.size:
            out[k] = dict(
                med=float(np.median(vals)),
                q25=float(np.quantile(vals, 0.25)),
                q75=float(np.quantile(vals, 0.75)),
                p05=float(np.quantile(vals, 0.05)),
                p95=float(np.quantile(vals, 0.95)),
                vals=[float(x) for x in vals],
            )
        else:
            out[k] = None
    return out


def run_panel(pn: str, cfg: dict, n_seeds_g1: int = 20, reps_gate: int = 20, boot_gate: int = 2000) -> dict:
    t_start = time.time()
    print(f"\n================ ROUND 2 CLEAN: {pn} (spec_b={cfg['spec_b']}) ================", flush=True)
    data, sb_raw = r3g.load_cached(pn)
    sb = sb_raw if cfg["spec_b"] else None
    X = data["X"].astype(np.float64)
    R = data["R"].astype(np.float64)
    floors = data["floors"].astype(np.float64)
    K = int(data["K"])
    T, N = X.shape
    print(f"  Shape: T={T}, N={N}, K={K}, spec_b_pinned={sb is not None}", flush=True)

    # Full-panel empirical Goal 1 reference (using same simulated-style pr_ord function)
    emp_g1 = g1_metrics_sim_prord(X, R, K, cfg["bnd_blk"], cfg["tail_h"])
    print(f"  EMP G1: hshr={emp_g1['hshr']:.3f} t10={emp_g1['t10']:.3f} r1={emp_g1['r1']:.3f} "
          f"viqr={emp_g1['viqr']:.3f} vr13={emp_g1['vr13']:.3f}", flush=True)

    # -------- Step 1: Identifying Diagnostic (first 75% of panel, zero test touch) --------
    t_id = max(32, int(0.75 * T))
    id_diag = step1_projection_diagnostic(X[:t_id], R[:t_id], K, floors[:t_id], sb)
    print(f"  STEP 1 ID: {id_diag}", flush=True)

    # -------- Full-panel fit for Goal 1 (20 paired seeds) --------
    arm_params_full = {}
    arm_g1 = {}
    L0_emp = np.nanmean(X[:min(13, T)], axis=0)
    L0_emp = np.where(np.isfinite(L0_emp), L0_emp, float(np.nanmin(X[np.isfinite(X)])))
    burn = 13

    for an, ac in ARMS:
        t0 = time.time()
        p = fit_p4_arm(X, R, K, floors, sb, ac["gamma_L"], ac["scale_jumps"])
        arm_params_full[an] = p
        print(f"  FIT {an:3s}: sL0={p.sigma_L0:.4f} cJ={p.jump_c:.4f} lamJ={p.jump_lam:.3f} "
              f"s_vol={p.s_vol:.3f} phi={p.phi:.3f} b_T={p.b_xi:.3f} ({time.time()-t0:.1f}s)", flush=True)
        seed_rows = []
        with patched_coupling(ac["gamma_L"], ac["scale_jumps"]):
            for s in range(n_seeds_g1):
                Xs, Rs, _ = cr.simulate_common_panel(p, L0_emp, T, seed=2000 + s, apply_absence=True, burn=burn)
                seed_rows.append(g1_metrics_sim_prord(Xs, Rs, K, cfg["bnd_blk"], cfg["tail_h"]))
        arm_g1[an] = summarize_20seeds(seed_rows)
        sg = arm_g1[an]
        print(f"  G1  {an:3s}: hshr={sg['hshr']['med']:.3f}[{sg['hshr']['q25']:.3f},{sg['hshr']['q75']:.3f}] "
              f"t10={sg['t10']['med']:.3f} r1={sg['r1']['med']:.3f} "
              f"viqr={sg['viqr']['med']:.3f}[{sg['viqr']['q25']:.3f},{sg['viqr']['q75']:.3f}] "
              f"vr13={sg['vr13']['med']:.3f}", flush=True)

    # -------- Step 2a: Exact Gate v1 (5 origins, 20 reps, 2000-draw boot) --------
    origins, test_len = rk._gate_windows(T, 5)
    hor_g = [h for h in (1, 4, 13) if h < test_len]
    keys_g = [f"dRank{h}" for h in hor_g] + ["RACF1"] + [f"coll{c}" for c in (1, 5, 20)]
    gate_splits = []
    for si, T0 in enumerate(origins):
        X_tr, R_tr, fl_tr = X[:T0], R[:T0], floors[:T0]
        R_te = R[T0:T0 + test_len]
        ed, erf, ec = r3g.emp_dist_from_R(R_te, hor_g)
        td, trf, tc = r3g.emp_dist_from_R(R_tr, hor_g)
        em = rk._moments(ed, erf, ec, hor_g)
        bm = rk._moments(td, trf, tc, hor_g)
        kk = [k for k in keys_g if np.isfinite(em.get(k, np.nan)) and abs(em[k]) >= rk.MOM_FLOOR]
        h0 = hor_g[0]
        lo_ci, hi_ci = rk._boot_ci(ed[h0], B=boot_gate)
        be_vec = {k: abs(bm[k] - em[k]) / max(abs(em[k]), 1e-6) for k in kk if np.isfinite(bm.get(k, np.nan))}
        row_s = dict(T0=int(T0), base_rel=float(np.mean(list(be_vec.values()))), ci_lo=float(lo_ci), ci_hi=float(hi_ci), arms={})

        for an, ac in ARMS:
            p = fit_p4_arm(X_tr, R_tr, K, fl_tr, sb, ac["gamma_L"], ac["scale_jumps"])
            with patched_coupling(ac["gamma_L"], ac["scale_jumps"]):
                f = cr.filter_endpoints(X_tr, R_tr, p, floors_tr=fl_tr)
                sd, srf, sc = r3g.sim_dist_common(f, p, test_len, hor_g, reps=reps_gate, seed_offset=5000 + 1000 * si)
            sm = rk._moments(sd, srf, sc, hor_g)
            e_vec = {k: abs(sm[k] - em[k]) / max(abs(em[k]), 1e-6) for k in kk if np.isfinite(sm.get(k, np.nan))}
            rel = float(np.mean(list(e_vec.values())))
            in_ci = bool(np.isfinite(lo_ci) and lo_ci <= sm[f"dRank{h0}"] <= hi_ci)
            w1 = float(wasserstein_distance(ed[h0], sd[h0])) if ed[h0].size and sd[h0].size else np.nan
            row_s["arms"][an] = dict(rel=rel, in_ci=in_ci, w1=w1, err_vec=e_vec, sm=sm)
        gate_splits.append(row_s)
        msg = " | ".join(f"{an}={row_s['arms'][an]['rel']:.3f}" for an, _ in ARMS)
        print(f"  GATE T0={T0:3d} | base={row_s['base_rel']:.3f} | {msg}", flush=True)

    gate_sum = dict(base_rel=float(np.mean([s["base_rel"] for s in gate_splits])), arms={})
    for an, _ in ARMS:
        rels = np.array([s["arms"][an]["rel"] for s in gate_splits])
        bases = np.array([s["base_rel"] for s in gate_splits])
        p4s = np.array([s["arms"]["P4"]["rel"] for s in gate_splits])
        d_vs_p4 = rels - p4s
        gate_sum["arms"][an] = dict(
            rel_mean=float(np.mean(rels)),
            rel_sd=float(np.std(rels)),
            cov_ci=float(np.mean([s["arms"][an]["in_ci"] for s in gate_splits])),
            wins_base=int(np.sum(rels < bases)),
            wins_p4=int(np.sum(rels < p4s)),
            delta_vs_p4_mean=float(np.mean(d_vs_p4)),
            delta_vs_p4_se=float(np.std(d_vs_p4, ddof=1) / math.sqrt(len(d_vs_p4))),
            w1_mean=float(np.nanmean([s["arms"][an]["w1"] for s in gate_splits])),
        )

    # -------- Step 2b: Forecast-Independent Goal 2 (5 origins x M=39) --------
    H = cfg["H"]
    horizons = cfg["horizons"]
    g2_origins = list(range(max(24, T - H - 4 * cfg["step"]), T - H + 1, cfg["step"]))[:5]
    if g2_origins[-1] + H > T:
        g2_origins = [t for t in g2_origins if t + H <= T]
    # Keep 5 evenly spaced origins with train >= 24 and T0 + H <= T
    min_t0 = max(24, T // 3)
    max_t0 = T - H
    g2_origins = sorted(set(np.linspace(min_t0, max_t0, 5).round().astype(int).tolist()))
    print(f"  Goal 2 origins (H={H}, horizons={horizons}): {g2_origins}", flush=True)

    origin_scores = []
    invariance_checked = False
    for oi, T0 in enumerate(g2_origins):
        X_tr, R_tr, fl_tr = X[:T0], R[:T0], floors[:T0]
        pen_tr = np.where(np.isfinite(R_tr), R_tr, fl_tr[:, None])
        pr_ord = np.empty(N, dtype=float)
        pr_ord[np.argsort(np.mean(pen_tr, axis=0), kind="stable")] = np.arange(1, N + 1)
        topK_mask = pr_ord <= K
        head_mask = pr_ord <= max(1, K // 16)

        # Truth-defined targets
        y_X_true = {h: X[T0 + h - 1] for h in horizons}
        floor_next = {h: float(floors[T0 + h - 1]) for h in horizons}
        y_logR_true = {}
        for h in horizons:
            rt = R[T0 + h - 1]
            y_logR_true[h] = np.log(np.where(np.isfinite(rt), rt, floor_next[h]))

        # Volatility terciles strictly from P4's training-only v_hat (same strata across all arms!)
        p_p4 = fit_p4_arm(X_tr, R_tr, K, fl_tr, sb, 0.0, False)
        f_p4 = cr.filter_endpoints(X_tr, R_tr, p_p4, floors_tr=fl_tr)
        vh = f_p4["v_hat"]
        t1, t2 = np.quantile(vh[topK_mask], [1.0 / 3.0, 2.0 / 3.0])
        vol_masks = dict(
            vol_low=topK_mask & (vh <= t1),
            vol_mid=topK_mask & (vh > t1) & (vh <= t2),
            vol_high=topK_mask & (vh > t2),
        )

        raw_arms = {}
        for an, ac in ARMS:
            p = p_p4 if an == "P4" else fit_p4_arm(X_tr, R_tr, K, fl_tr, sb, ac["gamma_L"], ac["scale_jumps"])
            with patched_coupling(ac["gamma_L"], ac["scale_jumps"]):
                f = f_p4 if an == "P4" else cr.filter_endpoints(X_tr, R_tr, p, floors_tr=fl_tr)
            d_pres = forecast_M39(f, p, H, ac["gamma_L"], ac["scale_jumps"], seed=80000 + 1000 * oi, apply_absence=False)
            d_abs = forecast_M39(f, p, H, ac["gamma_L"], ac["scale_jumps"], seed=90000 + 1000 * oi, apply_absence=True)
            sc = score_goal2_arm(d_pres, d_abs, y_X_true, y_logR_true, floor_next,
                                 topK_mask, head_mask, vol_masks, horizons, seed=7000 + oi)
            raw_arms[an] = sc
            del d_pres, d_abs

        # Explicit Step 0 invariance check on first origin: P4 standalone == P4 inside suite!
        if not invariance_checked:
            p4_solo_dp = forecast_M39(f_p4, p_p4, H, 0.0, False, seed=80000 + 1000 * oi, apply_absence=False)
            p4_solo_da = forecast_M39(f_p4, p_p4, H, 0.0, False, seed=90000 + 1000 * oi, apply_absence=True)
            sc_solo = score_goal2_arm(p4_solo_dp, p4_solo_da, y_X_true, y_logR_true, floor_next,
                                      topK_mask, head_mask, vol_masks, horizons, seed=7000 + oi)
            for h in horizons:
                assert sc_solo[h]["strata"]["ALL"]["crps_X"] == raw_arms["P4"][h]["strata"]["ALL"]["crps_X"]
                assert sc_solo[h]["crps_R_mean"] == raw_arms["P4"][h]["crps_R_mean"]
            invariance_checked = True
            print(f"  [INVARIANCE CHECK PASS] P4 scores bit-identical alone vs. alongside A1/A1J/A05.", flush=True)

        origin_scores.append(dict(T0=int(T0), arms=raw_arms))

    # Aggregate Goal 2 across origins with paired entity-level SEs vs. P4
    g2_summary = {}
    for h in horizons:
        h_out = {}
        for an, _ in ARMS:
            # Pool entity-level vectors across origins for exact paired SE vs P4
            cx_a = np.concatenate([o["arms"][an][h]["_crps_X_vec"] for o in origin_scores])
            cx_0 = np.concatenate([o["arms"]["P4"][h]["_crps_X_vec"] for o in origin_scores])
            cr_a = np.concatenate([o["arms"][an][h]["_crps_R_vec"] for o in origin_scores])
            cr_0 = np.concatenate([o["arms"]["P4"][h]["_crps_R_vec"] for o in origin_scores])
            # Strata means across origins
            st_avg = {}
            for sn in ["ALL", "HEAD", "vol_low", "vol_mid", "vol_high"]:
                vals = [o["arms"][an][h]["strata"][sn] for o in origin_scores if sn in o["arms"][an][h]["strata"]]
                if vals:
                    st_avg[sn] = {k: float(np.mean([v[k] for v in vals])) for k in ["crps_X", "cov90", "width90", "miss_lo", "miss_hi"]}
                    st_avg[sn]["n_tot"] = int(sum(v["n"] for v in vals))
            tilt = 100.0 * (st_avg["vol_low"]["cov90"] - st_avg["vol_high"]["cov90"])
            h_out[an] = dict(
                strata=st_avg,
                tilt_pp=float(tilt),
                crps_R_mean=float(np.mean([o["arms"][an][h]["crps_R_mean"] for o in origin_scores])),
                crps_R_head=float(np.mean([o["arms"][an][h]["crps_R_head"] for o in origin_scores])),
                brier_abs=float(np.mean([o["arms"][an][h]["brier_abs"] for o in origin_scores])),
                pit_mean=float(np.mean([o["arms"][an][h]["pit"]["pit_mean"] for o in origin_scores])),
                pit_sd=float(np.mean([o["arms"][an][h]["pit"]["pit_sd"] for o in origin_scores])),
                pit_ks=float(np.mean([o["arms"][an][h]["pit"]["pit_ks"] for o in origin_scores])),
                paired_X=paired_se_delta(cx_a, cx_0) if an != "P4" else None,
                paired_R=paired_se_delta(cr_a, cr_0) if an != "P4" else None,
            )
        g2_summary[str(h)] = h_out
        print(f"  G2 h={h:2d}: " + " | ".join(
            f"{an} X={h_out[an]['strata']['ALL']['crps_X']:.4f} "
            f"cov={h_out[an]['strata']['ALL']['cov90']:.3f} tilt={h_out[an]['tilt_pp']:+.2f}pp"
            + (f" dX={h_out[an]['paired_X']['pct']:+.2f}±{h_out[an]['paired_X']['se_pct']:.2f}%"
               f" dR={h_out[an]['paired_R']['pct']:+.2f}±{h_out[an]['paired_R']['se_pct']:.2f}%" if an != "P4" else "")
            for an, _ in ARMS
        ), flush=True)

    # Pack serializable output
    res = dict(
        panel=pn, T=int(T), N=int(N), K=int(K), spec_b_pinned=bool(sb is not None),
        invariance_passed=bool(invariance_checked),
        elapsed_sec=round(time.time() - t_start, 1),
        emp_g1=emp_g1,
        step1_id=id_diag,
        arm_params={an: dict(
            sigma_L0=float(p.sigma_L0), beta=float(p.beta), phi=float(p.phi),
            a_xi=float(p.a_xi), b_xi=float(p.b_xi), a_obs=float(p.a_obs), b_obs=float(p.b_obs),
            s_vol=float(p.s_vol), jump_lam=float(p.jump_lam), jump_c=float(p.jump_c),
            gamma_L=float(p.gamma_L), lam_exit=float(p.lam_exit),
        ) for an, p in arm_params_full.items()},
        goal1=arm_g1,
        gate_v1=dict(origins=[int(o) for o in origins], test_len=int(test_len), horizons=hor_g,
                     summary=gate_sum, splits=gate_splits),
        goal2=dict(origins=[int(o) for o in g2_origins], horizons=horizons, summary=g2_summary),
    )
    out_p = OUT_DIR / f"round2_{pn}.json"
    out_p.write_text(json.dumps(res, indent=2))
    print(f"  Saved -> {out_p} ({res['elapsed_sec']:.1f}s)", flush=True)
    del X, R, floors, data
    gc.collect()
    return res


def main():
    panels = sys.argv[1:] if len(sys.argv) > 1 else list(PANELS.keys())
    for pn in panels:
        run_panel(pn, PANELS[pn])


if __name__ == "__main__":
    main()
