#!/usr/bin/env python3
"""Gradient-boosted location-scale forecaster: the flexible statistical baseline of the overnight push
(Goal 3, 2026-12-17; llm_fitting/runs/2026-12-17_overnight/NIGHT_PLAN_CLAUDE_2026-12-17.md).

Purpose
-------
A forecaster that is trained on the forecasting loss with many free parameters (hundreds of trees), to
set beside the 9-scalar generative model, which is fitted to moments and never to a score. It forecasts
an endpoint's centred log activity h weeks ahead, conditional on the endpoint being present then.

API (frozen; the main session registers it in the prospective Hacker News protocol)
---
    forecast_gbm(X_tr, R_tr, floors_tr, K, horizons, cohort_idx, n_ens=39, seed=0, return_info=False)
        -> {h: ens}                     ens has shape (len(cohort_idx), n_ens)
        -> ({h: ens}, {h: info})        when return_info=True

    X_tr, R_tr  (T0 x N) training arrays exactly as the lean caches store them: log1p(activity), NaN when
                absent; weekly rank within the universe, NaN when absent.
    floors_tr   (T0,) absence floor per week (number ranked + 1), as in the caches.
    K           top-K size (the centring median is taken over entities with R <= K).
    horizons    iterable of positive ints.
    cohort_idx  column indices to forecast (normally: training top-K by permanent rank, present at T0-1).
    ens         draws of X_{T0-1+h} - med_K(T0-1+h) given presence at T0-1+h: the same units as
                round3_gold_benchmark._forecast_exact_single_pass(...)[h]["X_cond"].

Method (fixed before any comparison arm was scored; nothing tuned on test weeks)
------
Centring.  med_K(t) = median of X[t] over entities with R[t] <= K; Xr = X - med_K.  Xff = Xr forward-
    filled through absent weeks (NaN before an entity's first observation).
Target, one model pair per horizon h.  y = Xr(t+h) - Xff(t), over rows (entity, t) with t + h <= T0-1,
    Xr(t+h) observed, and the entity observed at least once by t.  All columns of the training arrays
    are eligible (in the caches the columns are the 4K universe).
Features at t only (no lookahead), 18 in all:
    Xff(t); absent-at-t flag; Xff(t) - Xff(t-k) for k = 1, 2, 4, 13; Xff(t) - EWMA_hl(t) for half-lives
    2, 4, 13, 26 weeks (EWMA of Xff from the first observation); rolling median of |Xr(s) - Xr(s-1)|
    over the 13 and 52 weeks ending at t (pairs observed in both weeks); share of weeks present over the
    13 and 52 weeks ending at t; consecutive weeks present ending at t; log rank at t with absent weeks
    at the floor; log expanding absence-penalized mean rank over weeks 0..t; weeks observed by t.
    The permanent-rank feature is the EXPANDING mean up to t, not the whole-window training mean: at
    t = T0-1 it equals the training permanent rank of parsimony_ablation_g2.py, and in training rows it
    carries no information from after t (the whole-window mean would leak later levels into rows at t).
Row budget.  At most ROW_CAP = 400,000 rows per horizon, a uniform random subsample without replacement
    (generator seed 1_000_003 * seed + h) when there are more candidates.
Time split.  The last VAL_FRAC = 15% of target weeks (target week t+h >= T0 - ceil(0.15 (T0 - h))) are
    the validation rows; the rest are the fitting rows.
Location.  HistGradientBoostingRegressor(loss="absolute_error", learning_rate=0.05, max_iter=1000,
    max_leaf_nodes=31, min_samples_leaf=200, no internal early stopping) on the fitting rows; the number
    of iterations n* = max(20, argmin of validation MAE over the staged predictions), i.e. early stopping
    on the last 15% of target weeks; the location model used for the forecast is refitted on ALL rows
    with max_iter = n*.  (The brief suggested max_iter = 300; on the first development smoke test the
    selected n* sat at the cap (279-300) at 8 of 9 horizons, so the cap, not the validation weeks, would
    have set the model size.  The cap was raised to 1000 on that evidence alone, before any score of the
    model arms P4 / M0_R6 was computed in this comparison; the smoke test had shown only the GBM's own
    X-CRPS, coverage and median-member MAE, and a no-change point MAE, at one origin of facebook_a and
    one of reddit_comments_ext.  Disclosure: at that facebook_a origin the 1000 cap then scored X-CRPS
    0.2720 / 0.3512 / 0.4866 / 0.5060 at h = 1 / 4 / 13 / 26 against 0.2713 / 0.3511 / 0.4854 / 0.5053
    at the 300 cap; the 1000 cap was kept, as decided beforehand.)
Scale.  Out-of-time residuals r on the validation rows (stage-1 model at n*).  Scale model: the same
    regressor class (absolute_error, max_iter=200, otherwise as above) fitted to |r|, cross-fitted over
    two halves of the validation rows split by entity parity so that the standardized residuals
    z = r / s are out-of-sample; the scale model used for the forecast is then fitted on all validation
    rows.  s is floored at 0.05 * median|r|.  With fewer than 1,000 validation rows the scale model is a
    constant, median|r|.
Members.  ens = Xff(T0-1) + loc + s * Z, Z drawn IID WITH REPLACEMENT from the pool of standardized
    validation residuals (generator seed 7919 * h + seed), independently for every entity and member.
    The brief proposed the fixed quantiles j/40 (j = 1..39) of that pool; that was changed before any
    evaluation because the harness scores every arm with the FAIR ensemble CRPS (an unbiased estimator
    for exchangeable random draws), and deterministic quantile members scored that way are biased low:
    for a calibrated Gaussian forecast and M = 39, fair-CRPS(j/40 quantiles) = 0.5517 against an exact
    CRPS of 0.5648 (-2.3%), while IID draws give 0.5646.  IID draws keep the comparison with the
    model ensembles (which are random draws) fair, and the exact [x_(2), x_(38)] interval keeps its
    distribution-free 0.90 coverage for a calibrated forecaster.  Set members="quantile" to get the
    j/40 members instead (not used in any registered score).
Determinism.  For fixed inputs and seed the output is deterministic: no feature subsampling, no random
    validation split, and every regressor gets random_state = (1_000_003 * seed + 31 * h + k) mod (2^31 - 1)
    (k = 0 location stage 1, 1 location refit, 2-4 scale fits), which fixes the 200,000-row subsample
    sklearn uses to place the histogram bin edges.  Threads follow OMP_NUM_THREADS; the output was
    identical at 4 and 8 OpenMP threads (facebook_a, first origin).
"""
from __future__ import annotations

import math
import warnings

import numpy as np
from sklearn.ensemble import HistGradientBoostingRegressor

VERSION = "gbm_ls_v1"
EWMA_HALF_LIVES = (2, 4, 13, 26)
CHANGE_LAGS = (1, 2, 4, 13)
MAD_WINDOWS = (13, 52)
PRES_WINDOWS = (13, 52)
ROW_CAP = 400_000
VAL_FRAC = 0.15
MIN_ITER = 20
MIN_VAL_ROWS_FOR_SCALE_MODEL = 1000
SCALE_FLOOR_FRAC = 0.05
LOC_PARAMS = dict(loss="absolute_error", learning_rate=0.05, max_iter=1000, max_leaf_nodes=31,
                  min_samples_leaf=200, l2_regularization=0.0, max_bins=255, early_stopping=False)
SCALE_PARAMS = dict(loss="absolute_error", learning_rate=0.05, max_iter=200, max_leaf_nodes=31,
                    min_samples_leaf=200, l2_regularization=0.0, max_bins=255, early_stopping=False)

FEATURE_NAMES = (
    ["level_ff", "absent_t"]
    + [f"chg_{k}" for k in CHANGE_LAGS]
    + [f"dev_ewma_{hl}" for hl in EWMA_HALF_LIVES]
    + [f"mad1_{w}" for w in MAD_WINDOWS]
    + [f"pres_{w}" for w in PRES_WINDOWS]
    + ["run_present", "log_rank_t", "log_perm_rank_exp", "n_obs"]
)


def topk_median(X: np.ndarray, R: np.ndarray, K: int) -> np.ndarray:
    """med_K(t): median of X[t] over entities with R[t] <= K (as parsimony_ablation_g2.py)."""
    T = X.shape[0]
    med = np.empty(T, dtype=np.float64)
    for t in range(T):
        m = np.isfinite(R[t]) & (R[t] <= K) & np.isfinite(X[t])
        if m.any():
            med[t] = float(np.median(X[t, m]))
        else:
            f = np.isfinite(X[t])
            med[t] = float(np.median(X[t, f])) if f.any() else 0.0
    return med


class _Prep:
    """Per-origin feature matrices, computed once and gathered at (t, i) pairs."""

    def __init__(self, X: np.ndarray, R: np.ndarray, floors: np.ndarray, K: int):
        X = np.asarray(X, dtype=np.float64)
        R = np.asarray(R, dtype=np.float64)
        T, N = X.shape
        self.T, self.N = T, N
        med = topk_median(X, R, K)
        Xr = X - med[:, None]
        obs = np.isfinite(Xr)
        Xff = Xr.copy()
        for t in range(1, T):
            m = ~obs[t]
            Xff[t, m] = Xff[t - 1, m]
        self.Xr = Xr.astype(np.float32)
        self.Xff = Xff.astype(np.float32)
        self.obs = obs
        self.n_obs = np.cumsum(obs, axis=0).astype(np.int32)
        self.ew = {}
        for hl in EWMA_HALF_LIVES:
            a = 1.0 - 0.5 ** (1.0 / hl)
            E = np.empty((T, N), dtype=np.float32)
            prev = np.full(N, np.nan)
            for t in range(T):
                x = Xff[t]
                prev = np.where(np.isfinite(prev), prev + a * (x - prev), x)
                E[t] = prev
            self.ew[hl] = E
        d1 = np.full((T, N), np.nan, dtype=np.float32)
        d1[1:] = (Xr[1:] - Xr[:-1]).astype(np.float32)
        self.absd1 = np.abs(d1)
        self.cum_obs = np.vstack([np.zeros((1, N), np.int32), self.n_obs])
        run = np.zeros((T, N), dtype=np.int16)
        r = np.zeros(N, dtype=np.int32)
        for t in range(T):
            r = np.where(obs[t], r + 1, 0)
            run[t] = np.minimum(r, 32000)
        self.run = run
        floors = np.asarray(floors, dtype=np.float64)
        pen = np.where(np.isfinite(R), R, floors[:, None])
        self.log_rank_now = np.log(np.maximum(pen, 1.0)).astype(np.float32)
        cum_pen = np.cumsum(pen, axis=0)
        self.log_pr_exp = np.log(np.maximum(cum_pen / np.arange(1, T + 1)[:, None], 1.0)).astype(np.float32)

    def features(self, t: np.ndarray, i: np.ndarray) -> np.ndarray:
        t = np.asarray(t, dtype=np.int64)
        i = np.asarray(i, dtype=np.int64)
        n = t.size
        cols = [self.Xff[t, i], (~self.obs[t, i]).astype(np.float32)]
        for k in CHANGE_LAGS:
            v = np.full(n, np.nan, dtype=np.float32)
            ok = t - k >= 0
            v[ok] = self.Xff[t[ok], i[ok]] - self.Xff[t[ok] - k, i[ok]]
            cols.append(v)
        for hl in EWMA_HALF_LIVES:
            cols.append(self.Xff[t, i] - self.ew[hl][t, i])
        for W in MAD_WINDOWS:
            offs = np.arange(-W + 1, 1)
            tt = t[:, None] + offs[None, :]
            valid = tt >= 0
            g = self.absd1[np.clip(tt, 0, None), i[:, None]]
            g = np.where(valid, g, np.nan)
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", category=RuntimeWarning)
                cols.append(np.nanmedian(g, axis=1).astype(np.float32))
        for W in PRES_WINDOWS:
            lo = np.maximum(t + 1 - W, 0)
            cnt = self.cum_obs[t + 1, i] - self.cum_obs[lo, i]
            cols.append((cnt / (t + 1 - lo)).astype(np.float32))
        cols.append(self.run[t, i].astype(np.float32))
        cols.append(self.log_rank_now[t, i])
        cols.append(self.log_pr_exp[t, i])
        cols.append(self.n_obs[t, i].astype(np.float32))
        return np.column_stack(cols).astype(np.float32)


def _fit_horizon(prep: _Prep, h: int, seed: int) -> dict | None:
    T = prep.T
    if T - h < 2:
        return None
    cand = prep.obs[h:, :] & (prep.n_obs[: T - h, :] >= 1)  # row index = t, target at t + h
    tt, ii = np.nonzero(cand)
    n_cand = int(tt.size)
    if n_cand < 50:
        return None
    rng = np.random.default_rng(1_000_003 * int(seed) + int(h))
    rs = lambda k: int((1_000_003 * int(seed) + 31 * int(h) + k) % (2 ** 31 - 1))  # noqa: E731
    if n_cand > ROW_CAP:
        sel = np.sort(rng.choice(n_cand, ROW_CAP, replace=False))
        tt, ii = tt[sel], ii[sel]
    y = (prep.Xr[tt + h, ii] - prep.Xff[tt, ii]).astype(np.float64)
    F = prep.features(tt, ii)
    n_tw = T - h
    cut = T - int(math.ceil(VAL_FRAC * n_tw))
    late = (tt + h) >= cut
    early = ~late
    if early.sum() < 50 or late.sum() < 50:
        # degenerate split: fit on everything with the full iteration budget, residuals in-sample
        loc = HistGradientBoostingRegressor(**LOC_PARAMS, random_state=rs(1)).fit(F, y)
        n_star = LOC_PARAMS["max_iter"]
        r_val = y - loc.predict(F)
        F_val, ii_val = F, ii
    else:
        loc1 = HistGradientBoostingRegressor(**LOC_PARAMS, random_state=rs(0)).fit(F[early], y[early])
        best_mae, best_n, best_pred = np.inf, None, None
        for k, pred in enumerate(loc1.staged_predict(F[late]), start=1):
            mae = float(np.mean(np.abs(y[late] - pred)))
            if mae < best_mae:
                best_mae, best_n, best_pred = mae, k, pred
        n_star = max(MIN_ITER, int(best_n))
        if n_star != best_n:
            for k, pred in enumerate(loc1.staged_predict(F[late]), start=1):
                if k == n_star:
                    best_pred = pred
                    break
        r_val = y[late] - best_pred
        F_val, ii_val = F[late], ii[late]
        loc = HistGradientBoostingRegressor(**{**LOC_PARAMS, "max_iter": n_star}, random_state=rs(1)).fit(F, y)
    abs_r = np.abs(r_val)
    floor = SCALE_FLOOR_FRAC * max(float(np.median(abs_r)), 1e-6)
    if r_val.size >= MIN_VAL_ROWS_FOR_SCALE_MODEL:
        z = np.empty_like(r_val)
        par = (ii_val % 2).astype(bool)
        for k_fold, a_mask in enumerate((par, ~par)):
            b_mask = ~a_mask
            if a_mask.sum() < 200 or b_mask.sum() < 1:
                z[b_mask] = r_val[b_mask] / max(float(np.median(abs_r)), floor)
                continue
            sm = HistGradientBoostingRegressor(**SCALE_PARAMS, random_state=rs(2 + k_fold)).fit(F_val[a_mask], abs_r[a_mask])
            z[b_mask] = r_val[b_mask] / np.maximum(sm.predict(F_val[b_mask]), floor)
        scale = HistGradientBoostingRegressor(**SCALE_PARAMS, random_state=rs(4)).fit(F_val, abs_r)
        const_scale = None
    else:
        const_scale = max(float(np.median(abs_r)), floor)
        z = r_val / const_scale
        scale = None
    z = z[np.isfinite(z)]
    return dict(loc=loc, scale=scale, const_scale=const_scale, floor=floor, z=z,
                info=dict(n_cand=n_cand, n_rows=int(tt.size), n_val=int(r_val.size), n_star=int(n_star),
                          val_mae=float(np.mean(abs_r)), z_q05=float(np.quantile(z, 0.05)),
                          z_q50=float(np.quantile(z, 0.5)), z_q95=float(np.quantile(z, 0.95))))


def forecast_gbm(X_tr, R_tr, floors_tr, K, horizons, cohort_idx, n_ens: int = 39, seed: int = 0,
                 return_info: bool = False, members: str = "iid"):
    """See the module docstring.  Returns {h: (len(cohort_idx), n_ens) array}."""
    cohort_idx = np.asarray(cohort_idx, dtype=np.int64).ravel()
    if cohort_idx.size == 0:
        out = {int(h): np.empty((0, n_ens)) for h in horizons}
        return (out, {int(h): dict(skipped=True) for h in horizons}) if return_info else out
    prep = _Prep(X_tr, R_tr, floors_tr, int(K))
    T0 = prep.T
    t_last = np.full(cohort_idx.size, T0 - 1, dtype=np.int64)
    F_c = prep.features(t_last, cohort_idx)
    base = prep.Xff[T0 - 1, cohort_idx].astype(np.float64)
    out, infos = {}, {}
    for h in horizons:
        h = int(h)
        fit = _fit_horizon(prep, h, seed)
        if fit is None:
            out[h] = np.full((cohort_idx.size, n_ens), np.nan)
            infos[h] = dict(skipped=True)
            continue
        loc = fit["loc"].predict(F_c)
        if fit["scale"] is not None:
            s = np.maximum(fit["scale"].predict(F_c), fit["floor"])
        else:
            s = np.full(cohort_idx.size, fit["const_scale"])
        if members == "quantile":
            Z = np.tile(np.quantile(fit["z"], np.arange(1, n_ens + 1) / (n_ens + 1.0)), (cohort_idx.size, 1))
        else:
            rng = np.random.default_rng(7919 * h + int(seed))
            Z = rng.choice(fit["z"], size=(cohort_idx.size, n_ens), replace=True)
        out[h] = base[:, None] + loc[:, None] + s[:, None] * Z
        infos[h] = fit["info"]
    if return_info:
        return out, infos
    return out
