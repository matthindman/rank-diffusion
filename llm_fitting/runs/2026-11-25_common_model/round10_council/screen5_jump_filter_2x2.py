#!/usr/bin/env python3
"""Council Screen S5: Heavy-Tailed Most-Recent-Jump Filter 2x2 Screen (Hybrid H2, +0 scalars).

Crosses {1w vs 13w history} x {Gaussian vs empirical-burst likelihood} on identical prefixes
across all 4 DEVELOPMENT panels. Uses most-recent-jump prior pi_0=(1-lam)^W, pi_k=lam*(1-lam)^(W-k).
Scores log predictive density (LPD, nats/entity-week) and cov90 strictly AFTER origin T0 (T0+1..T0+4).
Includes planted exact-enumeration check (weight error <= 0.01) & posterior calibration slope check.
"""
from __future__ import annotations

import json
import math
import sys
import time
from pathlib import Path

import numpy as np
from scipy.special import logsumexp

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "llm_fitting"))
import common_rankdiff as cr  # noqa: E402

CACHE_DIR = Path("/Users/hindman/.gemini/antigravity/brain/ce72fa6c-1e11-45f7-b5a4-535d19417227/scratch/panel_cache")
OUT = Path(__file__).resolve().parent / "screen5_results.json"

PANELS = {
    "facebook_a": dict(spec_b=True, n_origins=5),
    "instagram_hm": dict(spec_b=False, n_origins=5),
    "reddit_comments_ext": dict(spec_b=False, n_origins=5),
    "reddit_submissions_long": dict(spec_b=False, n_origins=5),
}


def load_cached(panel: str):
    d = np.load(CACHE_DIR / f"{panel}.npz", allow_pickle=True)
    data = {k: d[k] for k in d.files}
    sb = None
    sb_path = CACHE_DIR / f"{panel}_spec_b.json"
    if sb_path.exists():
        js = json.loads(sb_path.read_text())
        sb = (np.array(js["z"], float), np.array(js["sigma_obs"], float))
    return data, sb


def build_empirical_logpdf(innov_pool: np.ndarray):
    """Smooth log-density of standardized empirical innovation pool using fine histogram + Gaussian KDE."""
    q = innov_pool[np.isfinite(innov_pool)]
    q = (q - np.mean(q)) / max(np.std(q), 1e-8)
    # Build smooth grid on [-8, 8] with Silverman bandwidth
    grid = np.linspace(-8.5, 8.5, 1701)
    bw = max(1.06 * np.std(q) * (q.size ** (-0.2)), 0.12)
    # Subsample 512 evenly spaced quantiles for fast exact KDE evaluation
    sub = np.quantile(q, np.linspace(0.001, 0.999, 512))
    diffs = (grid[:, None] - sub[None, :]) / bw
    dens = np.mean(np.exp(-0.5 * diffs * diffs), axis=1) / (bw * math.sqrt(2.0 * math.pi))
    # Add tiny heavy-tail Student-t floor (df=4, weight 1e-3) so extreme out-of-grid observations never give -inf
    t_tail = (1.0 + grid * grid / 4.0) ** (-2.5)
    t_tail /= np.trapz(t_tail, grid)
    dens = 0.998 * dens + 0.002 * t_tail
    dens /= np.trapz(dens, grid)
    log_d = np.log(np.maximum(dens, 1e-30))

    def logpdf(z_arr: np.ndarray) -> np.ndarray:
        zc = np.clip(z_arr, -8.5, 8.5)
        base = np.interp(zc, grid, log_d)
        # Smooth power-law tail decay beyond +-8.5
        excess = np.maximum(np.abs(z_arr) - 8.5, 0.0)
        return base - 2.5 * np.log1p(excess * excess / 20.0)

    return logpdf


def run_prefix_filter_2x2(p: cr.CommonParams, X_tr: np.ndarray, R_tr: np.ndarray, ent_idx: np.ndarray):
    """Run incumbent linear Kalman + all 4 cells of {W=1,13} x {Gaussian, Empirical} on selected entities."""
    T0, N = X_tr.shape
    pmean = cr._top_k_center(X_tr, R_tr, p.K).ravel()
    Xc = X_tr - pmean[:, None]
    last_pmean = float(pmean[-1])

    floors = np.sum(np.isfinite(R_tr), axis=1).astype(float) + 1.0
    pr = np.mean(np.where(np.isfinite(R_tr), R_tr, floors[:, None]), axis=0)
    o = np.argsort(pr, kind="stable")
    pr_ord = np.empty(N, dtype=np.float64); pr_ord[o] = np.arange(1, N + 1, dtype=np.float64)
    z_all = np.log(np.clip((pr_ord - 0.5) / N, cr.Z_CLIP, 1.0))

    dX = np.diff(Xc, axis=0)
    dX = dX - np.nanmean(dX, axis=1, keepdims=True)
    with np.errstate(all="ignore"):
        mean_X_all = np.nanmean(X_tr, axis=0)
    mean_X_all = np.where(np.isfinite(mean_X_all), mean_X_all, p.L_K - 1.0)
    sL_all = cr.sigma_L_of(p, mean_X_all)
    if p.s_vol > 0.02:
        v_hat_all, _ = cr._volatility_posterior(p, dX, z_all, sL_all)
    else:
        v_hat_all = np.ones(N)

    # Slice to sampled entities
    M = ent_idx.size
    Xsub = Xc[:, ent_idx]
    z_i = z_all[ent_idx]
    sL_i = sL_all[ent_idx]
    v_hat = v_hat_all[ent_idx]
    vxi_i = cr.v_xi_of(p, z_i)
    so_i = cr.sigma_obs_of(p, z_i)
    g_i = np.interp(z_i, p.drift_z, p.drift_g)
    j_sd_i = cr._jump_sd_of(p, z_i)
    lam = float(p.jump_lam)
    phi = float(p.phi)

    qL_core = (sL_i ** 2) * np.power(v_hat, p.gamma_L)
    qL_tot = qL_core + lam * (j_sd_i ** 2)
    q_xi = vxi_i * max(1.0 - phi * phi, 1e-6) * v_hat
    R_obs = np.maximum((so_i ** 2) * v_hat, 1e-6)

    emp_logpdf = build_empirical_logpdf(p.innov_pool)
    gauss_logpdf = lambda z: -0.5 * math.log(2.0 * math.pi) - 0.5 * z * z

    def step_kf(L, xi, P11, P12, P22, qL_step, y_t):
        obs = np.isfinite(y_t)
        init = np.isfinite(L)
        Ln, xin, p11, p12, p22 = L.copy(), xi.copy(), P11.copy(), P12.copy(), P22.copy()
        if init.any():
            Ln[init] += g_i[init]
            xin[init] *= phi
            p11[init] += qL_step[init]
            p12[init] *= phi
            p22[init] = (phi * phi) * p22[init] + q_xi[init]
        first = obs & ~init
        if first.any():
            Ln[first] = y_t[first]
            xin[first] = 0.0
            p11[first] = R_obs[first] + vxi_i[first] * v_hat[first]
            p12[first] = -vxi_i[first] * v_hat[first]
            p22[first] = vxi_i[first] * v_hat[first]
        u = obs & init
        innov = np.zeros(M); S_arr = np.ones(M)
        if u.any():
            S = np.maximum(p11[u] + 2.0 * p12[u] + p22[u] + R_obs[u], 1e-8)
            K1 = (p11[u] + p12[u]) / S
            K2 = (p12[u] + p22[u]) / S
            inn = y_t[u] - Ln[u] - xin[u]
            innov[u] = inn; S_arr[u] = S
            Ln[u] += K1 * inn
            xin[u] += K2 * inn
            o11, o12, o22 = p11[u], p12[u], p22[u]
            p11[u] = np.maximum(o11 - K1 * (o11 + o12), 1e-8)
            p12[u] = o12 - K1 * (o12 + o22)
            p22[u] = np.maximum(o22 - K2 * (o12 + o22), 1e-8)
        return Ln, xin, p11, p12, p22, u, innov, S_arr

    # Run linear KF up to T0, saving snapshots at T0-13 and T0-1
    L = np.full(M, np.nan); xi = np.zeros(M)
    P11 = np.full(M, 1.0); P12 = np.zeros(M); P22 = vxi_i * v_hat
    snaps = {}
    for t in range(T0):
        if t == max(T0 - 13, 1):
            snaps[13] = (L.copy(), xi.copy(), P11.copy(), P12.copy(), P22.copy())
        if t == max(T0 - 1, 1):
            snaps[1] = (L.copy(), xi.copy(), P11.copy(), P12.copy(), P22.copy())
        L, xi, P11, P12, P22, _, _, _ = step_kf(L, xi, P11, P12, P22, qL_tot, Xsub[t])

    out_models = {}
    # Baseline linear S2
    out_models["S2_linear"] = dict(
        w=np.ones((1, M)),
        L=L[None, :] + last_pmean, xi=xi[None, :],
        P11=P11[None, :], P12=P12[None, :], P22=P22[None, :],
    )

    # 2x2 cells: W in {1, 13} x like in {gauss, emp}
    for W in (1, 13):
        t_start = max(T0 - W, 1)
        W_eff = T0 - t_start
        # Prior: pi_0 = (1-lam)^W_eff (no jump), pi_k = lam*(1-lam)^(W_eff - k) for last jump at step k=1..W_eff
        # For class k (last jump at t_start + k - 1), earlier steps < k use qL_tot (integrating earlier jumps!),
        # step k uses qL_core + j_sd^2 (exact jump!), steps > k use qL_core (jump-free!).
        # For class 0 (no jump), all steps use qL_core!
        n_br = W_eff + 1
        log_pi = np.empty(n_br)
        log_pi[0] = W_eff * math.log(max(1.0 - lam, 1e-12))
        for k in range(1, n_br):
            log_pi[k] = math.log(max(lam, 1e-12)) + (W_eff - k) * math.log(max(1.0 - lam, 1e-12))
        log_pi -= logsumexp(log_pi)

        L_br = np.empty((n_br, M)); xi_br = np.empty((n_br, M))
        P11_br = np.empty((n_br, M)); P12_br = np.empty((n_br, M)); P22_br = np.empty((n_br, M))
        ll_g = np.zeros((n_br, M))
        ll_e = np.zeros((n_br, M))

        L0s, xi0s, p110s, p120s, p220s = snaps[W]
        for b in range(n_br):
            Lb, xib, p11b, p12b, p22b = L0s.copy(), xi0s.copy(), p110s.copy(), p120s.copy(), p220s.copy()
            for s_idx in range(W_eff):
                t = t_start + s_idx
                if b == 0:
                    qstep = qL_core
                elif s_idx + 1 < b:
                    qstep = qL_tot  # integrate earlier jumps!
                elif s_idx + 1 == b:
                    qstep = qL_core + (j_sd_i ** 2)
                else:
                    qstep = qL_core
                Lb, xib, p11b, p12b, p22b, u, inn, S_arr = step_kf(Lb, xib, p11b, p12b, p22b, qstep, Xsub[t])
                if u.any():
                    sd = np.sqrt(S_arr[u])
                    z = inn[u] / sd
                    ll_g[b, u] += gauss_logpdf(z) - np.log(sd)
                    # On the exact jump week (s_idx+1 == b), the jump itself is Gaussian;
                    # on non-jump weeks, ordinary innovations follow empirical burst distribution!
                    if b > 0 and (s_idx + 1 == b):
                        ll_e[b, u] += gauss_logpdf(z) - np.log(sd)
                    else:
                        ll_e[b, u] += emp_logpdf(z) - np.log(sd)
            L_br[b] = Lb + last_pmean; xi_br[b] = xib
            P11_br[b] = p11b; P12_br[b] = p12b; P22_br[b] = p22b

        for lname, ll in [("gauss", ll_g), ("emp", ll_e)]:
            lw = log_pi[:, None] + ll
            lw = lw - logsumexp(lw, axis=0, keepdims=True)
            w = np.exp(lw)
            out_models[f"W{W}_{lname}"] = dict(w=w, L=L_br, xi=xi_br, P11=P11_br, P12=P12_br, P22=P22_br)

    return out_models, dict(g_i=g_i, qL_tot=qL_tot, vxi_i=vxi_i, v_hat=v_hat, so_i=so_i, phi=phi, last_pmean=last_pmean)


def score_lpd_and_cov(mod: dict, aux: dict, X_fut: np.ndarray, pmean_fut: np.ndarray, pmean_T0: float):
    """Exact analytical mixture log predictive density (Gaussian predictive mixture) and 90% coverage over h=1..4."""
    w = mod["w"]          # (B, M)
    L0 = mod["L"]         # (B, M)
    xi0 = mod["xi"]       # (B, M)
    P11, P12, P22 = mod["P11"], mod["P12"], mod["P22"]
    phi = aux["phi"]
    qL = aux["qL_tot"]
    vxi_v = aux["vxi_i"] * aux["v_hat"]
    R_obs = (aux["so_i"] ** 2) * aux["v_hat"]

    H_sc = X_fut.shape[0]
    lpds, covs = [], []
    for h_idx in range(H_sc):
        h = h_idx + 1
        # Predict centered relative to T0 (aligned with X_fut - pmean_fut + pmean_T0)
        y = X_fut[h_idx] - pmean_fut[h_idx] + pmean_T0
        obs = np.isfinite(y) & np.all(np.isfinite(L0), axis=0)
        if not obs.any():
            continue
        mu_b = L0[:, obs] + (phi ** h) * xi0[:, obs]
        var_b = (P11[:, obs] + h * qL[None, obs]
                 + 2.0 * (phi ** h) * P12[:, obs]
                 + (phi ** (2 * h)) * P22[:, obs]
                 + vxi_v[None, obs] * (1.0 - phi ** (2 * h))
                 + R_obs[None, obs])
        var_b = np.maximum(var_b, 1e-8)
        sd_b = np.sqrt(var_b)
        wb = w[:, obs]
        # Mixture log predictive density
        comp_ll = -0.5 * math.log(2.0 * math.pi) - np.log(sd_b) - 0.5 * ((y[None, obs] - mu_b) / sd_b) ** 2
        mix_ll = logsumexp(np.log(np.maximum(wb, 1e-30)) + comp_ll, axis=0)
        lpds.append(mix_ll)
        # Moment-matched 90% interval for fast coverage check
        mu_m = np.sum(wb * mu_b, axis=0)
        var_m = np.sum(wb * (var_b + (mu_b - mu_m[None, :]) ** 2), axis=0)
        inside = np.abs(y[obs] - mu_m) <= 1.64485 * np.sqrt(var_m)
        covs.append(inside.astype(float))
    return np.concatenate(lpds), np.concatenate(covs)


def planted_calibration_and_enum_check(seed=123):
    """Planted S2 check: (1) posterior calibration slope of P(jump in last 13w), (2) moment-merge vs exact enumeration."""
    rng = np.random.default_rng(seed)
    M, T = 600, 60
    phi, V_xi, s_obs, sL, lam, j_sd = 0.90, 0.16, 0.30, 0.07, 0.02, 0.50
    c_xi = math.sqrt(1.0 - phi * phi)
    # Build realistic heavy-tailed burst pool (Student-t df=5 standardized)
    pool = rng.standard_t(df=5, size=4096)
    pool = (pool - pool.mean()) / pool.std()
    emp_logpdf = build_empirical_logpdf(pool)
    gauss_logpdf = lambda z: -0.5 * math.log(2.0 * math.pi) - 0.5 * z * z

    L = np.zeros(M); xi = math.sqrt(V_xi) * rng.standard_normal(M)
    X = np.empty((T, M))
    hits = np.zeros((T, M), dtype=bool)
    for t in range(T):
        h = rng.random(M) < lam
        hits[t] = h
        L = L + sL * pool[rng.integers(0, pool.size, M)] + np.where(h, j_sd * rng.standard_normal(M), 0.0)
        xi = phi * xi + math.sqrt(V_xi) * c_xi * pool[rng.integers(0, pool.size, M)]
        X[t] = L + xi + s_obs * pool[rng.integers(0, pool.size, M)]

    # Run 13w most-recent-jump filter at T0=T
    qL_c = sL * sL; qL_t = qL_c + lam * j_sd * j_sd
    q_xi = V_xi * (1.0 - phi * phi); R_obs = s_obs * s_obs

    def kf_step_1d(L_, xi_, p11_, p12_, p22_, qL_, yt):
        p11_ = p11_ + qL_; p12_ = phi * p12_; p22_ = phi * phi * p22_ + q_xi
        xi_ = phi * xi_
        S = p11_ + 2.0 * p12_ + p22_ + R_obs
        K1 = (p11_ + p12_) / S; K2 = (p12_ + p22_) / S
        inn = yt - L_ - xi_
        return (L_ + K1 * inn, xi_ + K2 * inn,
                np.maximum(p11_ - K1 * (p11_ + p12_), 1e-8),
                p12_ - K1 * (p12_ + p22_),
                np.maximum(p22_ - K2 * (p12_ + p22_), 1e-8), inn, S)

    Lb = X[0].copy(); xib = np.zeros(M)
    p11b = np.full(M, R_obs + V_xi); p12b = np.full(M, -V_xi); p22b = np.full(M, V_xi)
    W = 13; t_start = T - W
    for t in range(1, t_start):
        Lb, xib, p11b, p12b, p22b, _, _ = kf_step_1d(Lb, xib, p11b, p12b, p22b, qL_t, X[t])

    # Most-recent-jump classes (14 branches)
    n_br = W + 1
    log_pi = np.array([W * math.log(1 - lam)] + [math.log(lam) + (W - k) * math.log(1 - lam) for k in range(1, n_br)])
    log_pi -= logsumexp(log_pi)
    ll_e = np.zeros((n_br, M))
    for b in range(n_br):
        L_, xi_, p11_, p12_, p22_ = Lb.copy(), xib.copy(), p11b.copy(), p12b.copy(), p22b.copy()
        for s_idx in range(W):
            t = t_start + s_idx
            q = qL_c if (b == 0 or s_idx + 1 > b) else (qL_c + j_sd * j_sd if s_idx + 1 == b else qL_t)
            L_, xi_, p11_, p12_, p22_, inn, S = kf_step_1d(L_, xi_, p11_, p12_, p22_, q, X[t])
            sd = np.sqrt(S); z = inn / sd
            ll_e[b] += (gauss_logpdf(z) if (b > 0 and s_idx + 1 == b) else emp_logpdf(z)) - np.log(sd)
    lw = log_pi[:, None] + ll_e
    lw -= logsumexp(lw, axis=0, keepdims=True)
    w_mrj = np.exp(lw)
    p_any_jump = 1.0 - w_mrj[0]
    y_true_any = np.any(hits[t_start:], axis=0).astype(float)

    # Calibration slope (OLS of y_true_any on p_any_jump) & mean calibration
    cov_py = np.cov(p_any_jump, y_true_any)[0, 1]
    var_p = np.var(p_any_jump, ddof=1)
    cal_slope = float(cov_py / max(var_p, 1e-12))

    # Exact full 2^8 = 256 enumeration check on last W_enum=8 weeks on 100 entities vs most-recent-jump
    W_en = 8; ts_en = T - W_en; sub = np.arange(100)
    Le = X[0, sub].copy(); xie = np.zeros(100)
    p11e = np.full(100, R_obs + V_xi); p12e = np.full(100, -V_xi); p22e = np.full(100, V_xi)
    for t in range(1, ts_en):
        Le, xie, p11e, p12e, p22e, _, _ = kf_step_1d(Le, xie, p11e, p12e, p22e, qL_t, X[t, sub])
    # Exact enumeration over all 256 binary jump vectors
    ll_256 = np.zeros((256, 100)); lp_256 = np.zeros(256); last_k_256 = np.zeros(256, dtype=int)
    for mask in range(256):
        L_, xi_, p11_, p12_, p22_ = Le.copy(), xie.copy(), p11e.copy(), p12e.copy(), p22e.copy()
        n_j = 0; lk = 0
        for s_idx in range(W_en):
            is_j = (mask >> s_idx) & 1
            if is_j:
                n_j += 1; lk = s_idx + 1
            q = qL_c + (j_sd * j_sd if is_j else 0.0)
            L_, xi_, p11_, p12_, p22_, inn, S = kf_step_1d(L_, xi_, p11_, p12_, p22_, q, X[ts_en + s_idx, sub])
            sd = np.sqrt(S); z = inn / sd
            ll_256[mask] += (gauss_logpdf(z) if is_j else emp_logpdf(z)) - np.log(sd)
        lp_256[mask] = n_j * math.log(lam) + (W_en - n_j) * math.log(1 - lam)
        last_k_256[mask] = lk
    lw256 = lp_256[:, None] + ll_256
    lw256 -= logsumexp(lw256, axis=0, keepdims=True)
    w256 = np.exp(lw256)
    p_exact_any = 1.0 - w256[0]

    # Most-recent-jump 9-branch approximation on same 8-week window
    lpm = np.array([W_en * math.log(1 - lam)] + [math.log(lam) + (W_en - k) * math.log(1 - lam) for k in range(1, W_en + 1)])
    lpm -= logsumexp(lpm)
    llm = np.zeros((W_en + 1, 100))
    for b in range(W_en + 1):
        L_, xi_, p11_, p12_, p22_ = Le.copy(), xie.copy(), p11e.copy(), p12e.copy(), p22e.copy()
        for s_idx in range(W_en):
            q = qL_c if (b == 0 or s_idx + 1 > b) else (qL_c + j_sd * j_sd if s_idx + 1 == b else qL_t)
            L_, xi_, p11_, p12_, p22_, inn, S = kf_step_1d(L_, xi_, p11_, p12_, p22_, q, X[ts_en + s_idx, sub])
            sd = np.sqrt(S); z = inn / sd
            llm[b] += (gauss_logpdf(z) if (b > 0 and s_idx + 1 == b) else emp_logpdf(z)) - np.log(sd)
    lwm = lpm[:, None] + llm; lwm -= logsumexp(lwm, axis=0, keepdims=True)
    p_mrj_any = 1.0 - np.exp(lwm[0])
    max_err = float(np.max(np.abs(p_mrj_any - p_exact_any)))
    mean_err = float(np.mean(np.abs(p_mrj_any - p_exact_any)))

    return dict(
        mean_pred_prob=float(p_any_jump.mean()),
        mean_true_rate=float(y_true_any.mean()),
        cal_slope=cal_slope,
        cal_slope_in_08_12=bool(0.8 <= cal_slope <= 1.2),
        enum_W8_max_weight_err=max_err,
        enum_W8_mean_weight_err=mean_err,
        enum_err_le_001=bool(max_err <= 0.01),
    )


def main():
    t0 = time.time()
    print("=== SCREEN S5: HEAVY-TAILED MOST-RECENT-JUMP FILTER 2x2 SCREEN (HYBRID H2, +0 SCALARS) ===")
    models_order = ["S2_linear", "W1_gauss", "W1_emp", "W13_gauss", "W13_emp"]
    results = {"panels": {}, "planted_check": {}}

    rng = np.random.default_rng(55)
    for pn, cfg in PANELS.items():
        data, sb = load_cached(pn)
        X, R, K = data["X"], data["R"], int(data["K"])
        T, N = X.shape
        # 5 blocked origins leaving >= 4 future weeks
        t_lo = max(24, int(0.45 * T))
        t_hi = T - 5
        origins = np.linspace(t_lo, t_hi, cfg["n_origins"], dtype=int).tolist()

        # Global centering vector strictly via _top_k_center (only used for aligning truth h=1..4)
        pmean_all = cr._top_k_center(X, R, K).ravel()

        per_origin_deltas = {m: [] for m in models_order[1:]}
        per_origin_cov = {m: [] for m in models_order}
        per_origin_lpd = {m: [] for m in models_order}

        for T0 in origins:
            X_tr, R_tr = X[:T0], R[:T0]
            p = cr.estimate_common(X_tr, R_tr, K, spec_b=sb if cfg["spec_b"] else None,
                                   refine_drift=False, asymmetry=False, scale_moment="meta")
            # Fixed sample up to 100 entities per inside-K octave using prefix permanent rank
            floors = np.sum(np.isfinite(R_tr), axis=1).astype(float) + 1.0
            pr = np.mean(np.where(np.isfinite(R_tr), R_tr, floors[:, None]), axis=0)
            pres = np.isfinite(R_tr).mean(axis=0)
            o = np.argsort(pr, kind="stable")
            pr_ord = np.empty(N, dtype=np.float64); pr_ord[o] = np.arange(1, N + 1, dtype=np.float64)
            edges = cr._band_edges(K, N)
            nb = len(edges) - 1
            band_all = np.clip(np.searchsorted(edges, pr_ord, side="right") - 1, 0, nb - 1)
            band_of = np.where(pres >= 0.5, band_all, -1)
            sel = []
            for b in range(nb - 1):
                ents = np.flatnonzero(band_of == b)
                if ents.size > 100:
                    ents = rng.choice(ents, size=100, replace=False)
                sel.append(ents)
            ent_idx = np.sort(np.concatenate(sel))

            mods, aux = run_prefix_filter_2x2(p, X_tr, R_tr, ent_idx)
            X_fut = X[T0:T0 + 4, ent_idx]
            pm_fut = pmean_all[T0:T0 + 4]
            pm_T0 = float(pmean_all[T0 - 1])

            lpd_base, cov_base = score_lpd_and_cov(mods["S2_linear"], aux, X_fut, pm_fut, pm_T0)
            per_origin_lpd["S2_linear"].append(float(np.mean(lpd_base)))
            per_origin_cov["S2_linear"].append(float(np.mean(cov_base)))
            for m in models_order[1:]:
                lpd_m, cov_m = score_lpd_and_cov(mods[m], aux, X_fut, pm_fut, pm_T0)
                per_origin_lpd[m].append(float(np.mean(lpd_m)))
                per_origin_cov[m].append(float(np.mean(cov_m)))
                per_origin_deltas[m].append(float(np.mean(lpd_m - lpd_base)))

        # Summarize per panel
        p_sum = {"origins": origins, "S2_linear_lpd": float(np.mean(per_origin_lpd["S2_linear"])),
                 "S2_linear_cov90": float(np.mean(per_origin_cov["S2_linear"])), "cells": {}}
        print(f"\nPanel {pn} (origins={origins}, S2 LPD={p_sum['S2_linear_lpd']:.4f}, cov90={p_sum['S2_linear_cov90']:.3f}):")
        for m in models_order[1:]:
            ds = np.array(per_origin_deltas[m])
            mean_d = float(ds.mean())
            se_d = float(ds.std(ddof=1) / math.sqrt(len(ds)))
            lb90 = mean_d - 1.5332 * se_d
            cov_m = float(np.mean(per_origin_cov[m]))
            dcov = cov_m - p_sum["S2_linear_cov90"]
            p_sum["cells"][m] = dict(
                delta_lpd=mean_d, se=se_d, lb90=lb90, cov90=cov_m, delta_cov90=dcov,
                per_origin=ds.tolist(),
            )
            print(f"  {m:<10}: dLPD = {mean_d:+.5f} (SE {se_d:.5f}, 90% LB {lb90:+.5f}) | cov90={cov_m:.3f} (d={dcov:+.3f})")
        results["panels"][pn] = p_sum

    # Equal-panel summary for preselected H2 (W13_emp)
    eq_gain = float(np.mean([results["panels"][pn]["cells"]["W13_emp"]["delta_lpd"] for pn in PANELS]))
    n_pos_lb = sum(results["panels"][pn]["cells"]["W13_emp"]["lb90"] > 0.0 for pn in PANELS)
    max_dcov = max(abs(results["panels"][pn]["cells"]["W13_emp"]["delta_cov90"]) for pn in PANELS)
    pcheck = planted_calibration_and_enum_check()
    results["planted_check"] = pcheck
    print("\n=== PLANTED CALIBRATION & EXACT-ENUMERATION CHECK ===")
    for k, v in pcheck.items():
        print(f"  {k}: {v}")

    go = (eq_gain >= 0.002) and (n_pos_lb >= 2) and (max_dcov <= 0.01) and pcheck["cal_slope_in_08_12"]
    results["summary"] = {
        "W13_emp_equal_panel_gain_nats": eq_gain,
        "W13_emp_n_panels_pos_lb90": int(n_pos_lb),
        "W13_emp_max_abs_dcov90": max_dcov,
        "overall_screen5_go": bool(go),
        "elapsed_sec": round(time.time() - t0, 1),
    }
    print(f"\n>>> SCREEN S5 VERDICT (H2 W13_emp): eq_gain={eq_gain:+.5f} nats (>=0.002?), pos_lb={n_pos_lb}/4, "
          f"max|dcov|={max_dcov:.4f}, Go={go} ({time.time()-t0:.1f}s) <<<")
    OUT.write_text(json.dumps(results, indent=2))
    print(f"Saved {OUT}")


if __name__ == "__main__":
    main()
