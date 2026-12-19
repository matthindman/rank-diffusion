#!/usr/bin/env python3
"""Experiment 2: Unified Cross-Platform Evaluation
(Brand-New Pre-Registered External Platforms + Local Development Panels)

Runs the FULL non-parametric stylized-fact battery + 4-model head-to-head
rolling-origin forecasting & calm-to-volatile coverage-tilt test:
  1. M_smooth  : Gaussian smooth diffusion (c_J=0, static v_i, gamma_L=0)
  2. M_P4_jump : Round 6 / P4-equivalent (discrete jumps c_J, static v_i, gamma_L=0)
  3. M_P4_gL1  : P4 with static v_i scaling lasting variance (gamma_L=1.0)
  4. M_SV_clock: Attention-Clock Stochastic Volatility (c_J=0, ZERO arbitrary lam_J=0.02,
                 exact 2D Kalman filter on [static mu_i, dynamic h_{i,t}], gamma_L=1.0)

Panels:
  EXTERNAL (pre-registered in PROTOCOL_EXTERNAL_PLATFORMS.md, SHA-256 frozen):
    - stackoverflow_views    (212w, K=2,500, multi-contributor, TRUE views)
    - stackoverflow_items    (212w, K=2,500, truncation-free question-count sensitivity)
    - github_stars           (208w, K=2,000, WatchEvent human stars)
    - github_activity        (208w, K=3,500, Watch+Fork+Issues+IssueComment)
  LOCAL DEVELOPMENT (T9 unmounted; using in-repo files):
    - facebook_cutdown       (88w, K=3,500)
    - instagram_hm           (52w, K=10,000, §2z-c censoring apparatus)
    - reddit_2024            (30w, K=5,000, short-horizon check only)

ZERO contact with sealed/reserved datasets. Zero edits to canonical repo files.
"""
from __future__ import annotations

import json
import math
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
import sv_theory as svt  # noqa: E402


# --------------------------------------------------------------------------- #
# Panel loading & exact universe construction (supports prefix-safe slicing!)
# --------------------------------------------------------------------------- #
def build_matrix(
    df: pd.DataFrame,
    K: int,
    buffer_mult: int = 4,
    count_col: str | None = None,
    t_max_idx: int | None = None,
) -> dict:
    """Build (T, N) log1p matrix X, rank matrix R, optional item-count matrix C_item."""
    dates = np.sort(df["date"].unique())
    if t_max_idx is not None:
        dates = dates[:t_max_idx]
        df = df[df["date"].isin(dates)]
    date_to_t = {d: i for i, d in enumerate(dates)}
    T = len(dates)

    df = df.copy()
    df["t"] = df["date"].map(date_to_t)
    df = df[df["metric_value"] > 0]
    # Rank within each week
    df["rk"] = df.groupby("t")["metric_value"].rank(method="first", ascending=False)
    floors = df.groupby("t")["rk"].max().reindex(range(T)).fillna(0.0).to_numpy(dtype=float) + 1.0

    # Absence-penalized permanent rank across [0..T-1]
    n_obs = df.groupby("entity_id")["t"].count()
    sum_rk = df.groupby("entity_id")["rk"].sum()
    total_floor = float(floors.sum())
    sum_fl_obs = df.groupby("entity_id")["t"].apply(lambda s: floors[s.to_numpy()].sum())
    # Exact mean penalized rank over all T weeks
    rperm = (sum_rk + (total_floor - sum_fl_obs)) / float(T)
    N_target = min(int(K * buffer_mult), len(rperm))
    keep_ids = rperm.nsmallest(N_target).index.to_numpy()
    id_to_j = {eid: j for j, eid in enumerate(keep_ids)}
    N = len(keep_ids)

    sub = df[df["entity_id"].isin(keep_ids)]
    tt = sub["t"].to_numpy(dtype=int)
    jj = sub["entity_id"].map(id_to_j).to_numpy(dtype=int)
    X = np.full((T, N), np.nan, dtype=np.float64)
    R = np.full((T, N), np.nan, dtype=np.float64)
    X[tt, jj] = np.log1p(sub["metric_value"].to_numpy(dtype=np.float64))
    R[tt, jj] = sub["rk"].to_numpy(dtype=np.float64)

    C_item = None
    if count_col is not None and count_col in sub.columns:
        C_item = np.full((T, N), np.nan, dtype=np.float64)
        C_item[tt, jj] = sub[count_col].to_numpy(dtype=np.float64)

    # Raw bottom-of-K weekly stats for intake gate check
    raw_at_K = df[df["rk"].between(max(1, K - 25), K + 25)].groupby("t")["metric_value"].median()
    raw_med_K = float(raw_at_K.median()) if len(raw_at_K) else np.nan
    raw_items_half = np.nan
    if count_col is not None and count_col in df.columns:
        itm = df[df["rk"].between(max(1, K // 2 - 25), K // 2 + 25)].groupby("t")[count_col].median()
        raw_items_half = float(itm.median()) if len(itm) else np.nan

    # Exact permanent rank order 1..N among kept entities
    pr_ord = np.arange(1, N + 1, dtype=float)
    return dict(
        X=X, R=R, C_item=C_item, floors=floors, pr_ord=pr_ord,
        T=T, N=N, K=K, dates=dates, keep_ids=keep_ids,
        raw_med_at_K=raw_med_K, raw_med_items_at_halfK=raw_items_half,
        full_df_min_date=str(pd.Timestamp(dates[0]).date()),
        full_df_max_date=str(pd.Timestamp(dates[-1]).date()),
    )


def load_panel_df(name: str) -> tuple[pd.DataFrame, int, str | None, bool]:
    """Returns (df, K, count_col, is_external)."""
    if name == "stackoverflow_views":
        df = pd.read_parquet(HERE / "data" / "stackoverflow_tags_weekly.parquet")
        return df, 2500, "item_count", True
    if name == "stackoverflow_items":
        df = pd.read_parquet(HERE / "data" / "stackoverflow_tags_weekly.parquet")
        df = df.copy()
        df["views_orig"] = df["metric_value"]
        df["metric_value"] = df["item_count"]
        return df, 2500, "item_count", True
    if name == "github_stars":
        df = pd.read_parquet(HERE / "data" / "github_activity_weekly.parquet")
        df = df[["date", "entity_id", "stars"]].rename(columns={"stars": "metric_value"})
        df = df[df["metric_value"] > 0].reset_index(drop=True)
        return df, 2000, None, True
    if name == "github_activity":
        df = pd.read_parquet(HERE / "data" / "github_activity_weekly.parquet")
        return df, 3500, None, True
    if name == "facebook_cutdown":
        df = pd.read_parquet(ROOT / "data" / "raw" / "fb_ranked_weekly_cutdown.parquet")
        df = df.rename(columns={"endpoint_id": "entity_id"})
        df["date"] = pd.to_datetime(df["date"])
        df["entity_id"] = df["entity_id"].astype(str)
        # Keep Era A clean slice matching repo standard (<= 2022-06-27)
        df = df[df["date"] <= pd.Timestamp("2022-06-27")].copy()
        return df[["date", "entity_id", "metric_value"]], 3500, None, False
    if name == "instagram_hm":
        df = pd.read_parquet(ROOT / "llm_fitting" / "ig_hm_totals_ts.parquet")
        df = df.rename(columns={"user_name": "entity_id", "n_posts": "item_count"})
        df["date"] = pd.to_datetime(df["date"])
        df["entity_id"] = df["entity_id"].astype(str)
        return df[["date", "entity_id", "metric_value", "item_count"]], 10000, "item_count", False
    if name == "reddit_2024":
        df = pd.read_parquet(ROOT / "data" / "reddit" / "reddit_weekly.parquet")
        df = df[["date", "endpoint_id", "submission_karma", "submission_count"]].rename(
            columns={"endpoint_id": "entity_id", "submission_karma": "metric_value", "submission_count": "item_count"}
        )
        df["date"] = pd.to_datetime(df["date"])
        df["entity_id"] = df["entity_id"].astype(str)
        return df, 5000, "item_count", False
    raise ValueError(f"Unknown panel: {name}")


# --------------------------------------------------------------------------- #
# Stylized-fact diagnostics (H-EXT-1, H-EXT-2, H-EXT-3)
# --------------------------------------------------------------------------- #
def compute_overtaking_exits(R: np.ndarray, K: int) -> dict:
    """Share of weekly top-K exits that are immediately visible below K or return within 13w."""
    T, N = R.shape
    tot_exits = 0
    imm_below = 0
    ret_13 = 0
    for t in range(T - 1):
        in_now = np.isfinite(R[t]) & (R[t] <= K)
        in_next = np.isfinite(R[t + 1]) & (R[t + 1] <= K)
        ex = np.flatnonzero(in_now & ~in_next)
        if ex.size == 0:
            continue
        tot_exits += int(ex.size)
        vis_next = np.isfinite(R[t + 1, ex])
        imm_below += int(vis_next.sum())
        if t + 1 < T - 1:
            t_hi = min(T, t + 14)
            rem = ex[~vis_next]
            if rem.size:
                ret_13 += int(np.any(np.isfinite(R[t + 2:t_hi, rem]), axis=0).sum())
    wk_rate = tot_exits / max((T - 1) * K, 1)
    return dict(
        weekly_exit_rate=round(wk_rate, 5),
        imm_below_share=round(imm_below / max(tot_exits, 1), 4),
        ret_13_share=round(ret_13 / max(tot_exits, 1), 4),
        imm_plus_ret_share=round((imm_below + ret_13) / max(tot_exits, 1), 4),
        total_exits=int(tot_exits),
    )


def compute_boundary_crossing_ratio(X: np.ndarray, R: np.ndarray, K: int, block: int = 13) -> dict:
    """Exact discrete-block boundary crossing ratio:
    R_bnd(k) = (reordering gain at rank k) / (sigma_k^2 * dt / (2 * S_k)).
    Pooled median over k in {K/16, K/8, K/4, K/2, K}.
    """
    T, N = X.shape
    nb = T // block
    if nb < 3:
        return {"pooled_ratio": None, "by_rank": {}}
    # Block mean log-activity per entity
    Xb = np.full((nb, N), np.nan)
    for b in range(nb):
        sl = X[b * block:(b + 1) * block]
        cnt = np.isfinite(sl).sum(axis=0)
        with np.errstate(all="ignore"):
            m = np.nanmean(sl, axis=0)
        Xb[b] = np.where(cnt >= max(1, block // 2), m, np.nan)
    # Use adjacent or 2-block gap pairs (dt = 2*block) to match paper convention
    gap = 2 if nb >= 4 else 1
    ranks_eval = [max(10, int(K // d)) for d in (16, 8, 4, 2, 1)]
    ranks_eval = sorted(set(r for r in ranks_eval if r < N - 20))
    ratios_all = {str(k): [] for k in ranks_eval}
    for b in range(nb - gap):
        a = Xb[b]
        c = Xb[b + gap]
        ok_a = np.isfinite(a)
        ok_c = np.isfinite(c)
        ok_both = ok_a & ok_c
        if ok_both.sum() < K:
            continue
        la = np.sort(a[ok_a])[::-1]
        lc = np.sort(c[ok_c])[::-1]
        # Cohort mean change of entities sitting above rank k at block b and present at b+gap
        oa = np.flatnonzero(ok_a)[np.argsort(-a[ok_a], kind="stable")]
        for k in ranks_eval:
            if k >= min(la.size, lc.size) - 5:
                continue
            top_ids = oa[:k]
            top_both = top_ids[ok_c[top_ids]]
            if top_both.size < max(5, int(0.5 * k)):
                continue
            # Observed change in top-k mean level minus members' mean change = exact reordering gain!
            d_lad = float(np.mean(lc[:k]) - np.mean(la[:k]))
            d_mem = float(np.mean(c[top_both] - a[top_both]))
            gain = d_lad - d_mem
            # Local lasting variance around rank k (centered on rank band [0.7k, 1.3k])
            lo = max(0, int(0.7 * k))
            hi = min(oa.size, int(1.3 * k))
            band_ids = oa[lo:hi]
            band_both = band_ids[ok_c[band_ids]]
            if band_both.size < 20:
                continue
            dx_band = c[band_both] - a[band_both]
            var_k = float(np.var(dx_band))
            # Local log-rank slope S_k = -dL / d(log r) using la
            k0 = max(1, int(0.7 * k))
            k1 = min(la.size - 1, int(1.3 * k))
            S_k = float((la[k0] - la[k1]) / max(math.log(k1 / k0), 1e-6))
            # Exact Fernholz-Gomez identity in mean-top-k units: Gain = sigma^2 / (2 * S_k)
            pred = var_k / max(2.0 * S_k, 1e-6)
            if pred > 1e-5:
                ratios_all[str(k)].append(gain / pred)
    by_rank = {k: round(float(np.median(v)), 3) for k, v in ratios_all.items() if v}
    all_v = [x for v in ratios_all.values() for x in v]
    return dict(
        block_w=block,
        gap_blocks=gap,
        pooled_ratio=round(float(np.median(all_v)), 3) if all_v else None,
        by_rank=by_rank,
    )


def compute_rank_turnover_profile(X: np.ndarray, K: int, block: int = 26) -> dict:
    """Block-to-block turnover fraction at top-10, K/64, K/16, K/4, K/2, K."""
    T, N = X.shape
    nb = T // block
    if nb < 2:
        return {}
    sets = []
    for b in range(nb):
        sl = X[b * block:(b + 1) * block]
        with np.errstate(all="ignore"):
            m = np.nanmean(sl, axis=0)
        cnt = np.isfinite(sl).sum(axis=0)
        m = np.where(cnt >= max(1, block // 2), m, -np.inf)
        sets.append(np.argsort(-m))
    ks = [("top10", 10), ("K/64", max(10, K // 64)), ("K/16", max(10, K // 16)),
          ("K/4", max(10, K // 4)), ("K/2", max(10, K // 2)), ("K", K)]
    out = {}
    for label, k in ks:
        trs = []
        for b in range(nb - 1):
            s0 = set(sets[b][:k].tolist())
            s1 = set(sets[b + 1][:k].tolist())
            trs.append(1.0 - len(s0 & s1) / k)
        out[label] = round(float(np.mean(trs)), 4)
    # Weekly rank-1 churn
    r1 = np.argmax(np.where(np.isfinite(X), X, -np.inf), axis=1)
    r1_churn = float(np.mean(r1[1:] != r1[:-1]))
    out["r1_weekly_churn"] = round(r1_churn, 4)
    return out


def compute_portfolio_and_asymmetry(X: np.ndarray, C_item: np.ndarray | None, pr_ord: np.ndarray, K: int) -> dict:
    """Test Finding 2 (portfolio diversification gamma_N, gamma_E), Finding 3 (N vs E lasting share
    and gapped decline-minus-rise asymmetry D), and Finding 4 (head share trajectory)."""
    T, N = X.shape
    sel = pr_ord <= K
    pmean = np.nanmedian(np.where(pr_ord[None, :] <= K, X, np.nan), axis=1, keepdims=True)
    Xc = X - pmean
    out: dict = {}

    # Head share trajectory (top K/64 arithmetic share of top-K total)
    hk = max(10, K // 64)
    act = np.expm1(np.clip(X, 0.0, 40.0))
    act = np.where(np.isfinite(act), act, 0.0)
    # Split into yearly blocks of 52 weeks
    ny = T // 52
    if ny >= 2:
        h_shares = []
        for y in range(ny):
            ym = act[y * 52:(y + 1) * 52].sum(axis=0)
            ord_y = np.argsort(-ym)
            topK = float(ym[ord_y[:K]].sum())
            topH = float(ym[ord_y[:hk]].sum())
            h_shares.append(round(topH / max(topK, 1e-12), 4))
        out["head_share_by_year"] = h_shares
        out["head_k"] = int(hk)
        # #1 occupant tenure
        r1 = np.argmax(act, axis=1)
        vals, cnts = np.unique(r1, return_counts=True)
        top_occ = int(vals[np.argmax(cnts)])
        occ_share_yr = []
        for y in range(ny):
            ym = act[y * 52:(y + 1) * 52].sum(axis=0)
            ord_y = np.argsort(-ym)
            occ_share_yr.append(round(float(ym[top_occ]) / max(float(ym[ord_y[:K]].sum()), 1e-12), 4))
        out["r1_mode_tenure_frac"] = round(float(cnts.max() / T), 4)
        out["r1_mode_share_by_year"] = occ_share_yr

    # Gapped asymmetry D = p_fall - p_rise (if T >= 120 weeks)
    if T >= 120:
        # Use 13w block averages separated by 13w gap: x = B1 - B0 (52w apart), y = B3 - B2 (52w apart)
        W, H, G = 13, 39, 13
        # Actually use standard disjoint annual-ish blocks: W=13, span=52, gap=13 -> total = 117w
        D_vals, rho_vals = [], []
        DN_vals, DE_vals = [], []
        for t0 in range(0, T - (2 * 52 + G) + 1, 13):
            b0 = np.nanmean(Xc[t0:t0 + W], axis=0)
            b1 = np.nanmean(Xc[t0 + 52 - W:t0 + 52], axis=0)
            b2 = np.nanmean(Xc[t0 + 52 + G:t0 + 52 + G + W], axis=0)
            b3 = np.nanmean(Xc[t0 + 104 + G - W:t0 + 104 + G], axis=0)
            ok = sel & np.isfinite(b0) & np.isfinite(b1) & np.isfinite(b2) & np.isfinite(b3)
            if ok.sum() < 200:
                continue
            dx = b1[ok] - b0[ok]
            dy = b3[ok] - b2[ok]
            # Demean within 8 log-rank strata (permanent rank!)
            ps = pr_ord[ok]
            edges = np.geomspace(1, K + 1, 9)
            bd = np.clip(np.searchsorted(edges, ps, side="right") - 1, 0, 7)
            for b in range(8):
                m = bd == b
                if m.sum() >= 10:
                    dx[m] -= dx[m].mean()
                    dy[m] -= dy[m].mean()
            rho_vals.append(float(np.corrcoef(dx, dy)[0, 1]))
            q10, q90 = np.quantile(dx, [0.10, 0.90])
            pf = float(np.mean(dy[dx <= q10]) / np.mean(dx[dx <= q10]))
            pr = float(np.mean(dy[dx >= q90]) / np.mean(dx[dx >= q90]))
            D_vals.append(pf - pr)

            if C_item is not None:
                lN = np.log1p(np.maximum(C_item, 0.0))
                lE = X - lN
                nb0, nb1 = np.nanmean(lN[t0:t0 + W], axis=0), np.nanmean(lN[t0 + 52 - W:t0 + 52], axis=0)
                nb2, nb3 = np.nanmean(lN[t0 + 52 + G:t0 + 52 + G + W], axis=0), np.nanmean(lN[t0 + 104 + G - W:t0 + 104 + G], axis=0)
                dyN = (nb3[ok] - nb2[ok])
                dyE = (np.nanmean(lE[t0 + 52 + G:t0 + 52 + G + W], axis=0)[ok] - np.nanmean(lE[t0 + 104 + G - W:t0 + 104 + G], axis=0)[ok]) * -1.0
                for b in range(8):
                    m = bd == b
                    if m.sum() >= 10:
                        dyN[m] -= dyN[m].mean()
                        dyE[m] -= dyE[m].mean()
                pfN = float(np.mean(dyN[dx <= q10]) / np.mean(dx[dx <= q10]))
                prN = float(np.mean(dyN[dx >= q90]) / np.mean(dx[dx >= q90]))
                pfE = float(np.mean(dyE[dx <= q10]) / np.mean(dx[dx <= q10]))
                prE = float(np.mean(dyE[dx >= q90]) / np.mean(dx[dx >= q90]))
                DN_vals.append(pfN - prN)
                DE_vals.append(pfE - prE)
        if D_vals:
            out["gapped_rho"] = round(float(np.mean(rho_vals)), 4)
            out["asymmetry_D"] = round(float(np.mean(D_vals)), 4)
            if DN_vals:
                out["asymmetry_D_N"] = round(float(np.mean(DN_vals)), 4)
                out["asymmetry_D_E"] = round(float(np.mean(DE_vals)), 4)

    # Portfolio diversification test & N vs E lasting variance share
    if C_item is not None and T >= 60:
        lN = np.log1p(np.maximum(C_item[:, sel], 0.0))
        lE = X[:, sel] - lN
        # 52w log-differences (or 26w if shorter)
        h_p = 52 if T >= 80 else 26
        dN = lN[h_p:] - lN[:-h_p]
        dE = lE[h_p:] - lE[:-h_p]
        dX = X[h_p:, sel] - X[:-h_p, sel]
        # Demean per week
        with np.errstate(all="ignore"):
            dN -= np.nanmean(dN, axis=1, keepdims=True)
            dE -= np.nanmean(dE, axis=1, keepdims=True)
            dX -= np.nanmean(dX, axis=1, keepdims=True)
            vX = float(np.nanvar(dX))
            vN = float(np.nanvar(dN))
            vE = float(np.nanvar(dE))
            mean_N = np.nanmean(C_item[:, sel], axis=0)
            sd_N = np.nanstd(dN, axis=0)
            sd_E = np.nanstd(dE, axis=0)
        out["share_var_N"] = round(vN / max(vX, 1e-12), 4)
        out["share_var_E"] = round(vE / max(vX, 1e-12), 4)
        ok_p = np.isfinite(mean_N) & (mean_N > 1.0) & np.isfinite(sd_N) & (sd_N > 1e-4) & np.isfinite(sd_E) & (sd_E > 1e-4)
        if ok_p.sum() >= 100:
            x_logN = np.log(mean_N[ok_p])
            # OLS slope of log(sd) vs log(mean_N): gamma = -slope
            gN = -float(np.polyfit(x_logN, np.log(sd_N[ok_p]), 1)[0])
            gE = -float(np.polyfit(x_logN, np.log(sd_E[ok_p]), 1)[0])
            out["gamma_N"] = round(gN, 4)
            out["gamma_E"] = round(gE, 4)
            out["item_range_ratio"] = round(float(np.quantile(mean_N[ok_p], 0.95) / max(np.quantile(mean_N[ok_p], 0.05), 1e-6)), 1)
    return out


# --------------------------------------------------------------------------- #
# Goal 2: Exact CRPS, Coverage & Calm-to-Volatile Coverage Tilt
# --------------------------------------------------------------------------- #
def crps_ensemble(ens: np.ndarray, y: np.ndarray) -> np.ndarray:
    """Exact sample CRPS for (n, M) ensemble forecasts vs (n,) observations y."""
    ok = np.all(np.isfinite(ens), axis=1) & np.isfinite(y)
    out = np.full(y.size, np.nan)
    if not ok.any():
        return out
    e = np.sort(ens[ok], axis=1)
    yo = y[ok]
    M = e.shape[1]
    term1 = np.mean(np.abs(e - yo[:, None]), axis=1)
    # Exact O(M log M) pairwise term: (1/M^2) * sum_{i<j} 2*(e_j - e_i) = (2/M^2) * sum_i (2i - M + 1) * e_i
    w = (2.0 * np.arange(M) - M + 1.0) / (M * M)
    term2 = e @ w
    out[ok] = term1 - term2
    return out


def eval_models_rolling_origins(name: str, df: pd.DataFrame, K: int, is_ext: bool) -> dict:
    """Evaluate 4 models strictly prefix-trained across 5 rolling origins x M=39."""
    full = build_matrix(df, K=K, buffer_mult=4)
    T = full["T"]
    if T >= 180:
        horizons = [1, 4, 13, 26, 52]
        origins = [int(T * f) for f in (0.45, 0.52, 0.59, 0.66, 0.73)]
    elif T >= 75:
        horizons = [1, 4, 13, 26]
        origins = [int(T * f) for f in (0.42, 0.49, 0.56, 0.63, 0.69)]
    elif T >= 45:
        horizons = [1, 4, 13]
        origins = [int(T * f) for f in (0.46, 0.53, 0.60, 0.67, 0.73)]
    else:
        horizons = [1, 4]
        origins = [int(T * f) for f in (0.50, 0.58, 0.66, 0.74, 0.82)]

    models = ["M_smooth", "M_P4_jump", "M_P4_gL1", "M_SV_clock", "rank_bin"]
    agg = {m: {str(h): {"crps": [], "cov90": [], "cov90_low": [], "cov90_high": [],
                        "crps_low": [], "crps_high": [], "crps_head": [], "logR_crps": []}
               for h in horizons} for m in models}
    # Also track tail ratio Var/IQR^2 of 13w & 26w/52w forecasts!
    tail_check = {m: {str(h): [] for h in horizons if h >= 13} for m in models[:4]}
    sv_origin_params = []

    for oi, T0 in enumerate(origins):
        # Strictly prefix-trained matrix (zero lookahead!)
        tr = build_matrix(df, K=K, buffer_mult=4, t_max_idx=T0)
        X_tr, R_tr, floors_tr = tr["X"], tr["R"], tr["floors"]
        keep_ids = tr["keep_ids"]
        N = tr["N"]
        pr_ord = tr["pr_ord"]
        pmean_tr = crd._top_k_center(X_tr, R_tr, K)
        Xc_tr = X_tr - pmean_tr

        # Build actual future values for those exact train entities (no lookahead!)
        id_to_j = {eid: j for j, eid in enumerate(keep_ids)}
        dates_all = np.sort(df["date"].unique())
        hor_obs = {}
        for h in horizons:
            t_target = T0 - 1 + h
            if t_target >= len(dates_all):
                continue
            dt_h = dates_all[t_target]
            sub_h = df[(df["date"] == dt_h) & (df["metric_value"] > 0)]
            if len(sub_h) == 0:
                continue
            sub_h = sub_h.copy()
            sub_h["rk"] = sub_h["metric_value"].rank(method="first", ascending=False)
            y_X = np.full(N, np.nan)
            y_R = np.full(N, np.nan)
            m_in = sub_h["entity_id"].isin(id_to_j)
            sub_m = sub_h[m_in]
            jj = sub_m["entity_id"].map(id_to_j).to_numpy(dtype=int)
            y_X[jj] = np.log1p(sub_m["metric_value"].to_numpy(dtype=np.float64))
            y_R[jj] = sub_m["rk"].to_numpy(dtype=np.float64)
            hor_obs[h] = (y_X, y_R)

        # Training volatility terciles within fixed permanent rank strata (top-K only!)
        dX_tr = np.diff(Xc_tr, axis=0)
        with np.errstate(all="ignore"):
            emp_vol = np.nanmedian(np.abs(dX_tr), axis=0)
        topK_mask = (pr_ord <= K) & np.isfinite(emp_vol) & (np.isfinite(X_tr).sum(axis=0) >= 8)
        vol_group = np.full(N, -1, dtype=int)  # 0=low, 1=mid, 2=high
        # Stratify inside 4 rank bands so vol_low vs vol_high compares SAME permanent rank!
        rb_edges = np.geomspace(1, K + 1, 5)
        for bi in range(4):
            bm = topK_mask & (pr_ord >= rb_edges[bi]) & (pr_ord < rb_edges[bi + 1] + (1 if bi == 3 else 0))
            if bm.sum() >= 30:
                q33, q67 = np.quantile(emp_vol[bm], [1.0 / 3.0, 2.0 / 3.0])
                vol_group[bm & (emp_vol <= q33)] = 0
                vol_group[bm & (emp_vol > q33) & (emp_vol < q67)] = 1
                vol_group[bm & (emp_vol >= q67)] = 2
        head_mask = pr_ord <= max(10, K // 16)

        # Fit base models STRICTLY on training prefix X_tr, R_tr
        p_jump = crd.estimate_common(X_tr, R_tr, K=K, floors=floors_tr, scale_moment="meta",
                                     asymmetry=False, innov_mode="gaussian", refine_drift=False)
        p_smooth = crd.estimate_common(X_tr, R_tr, K=K, floors=floors_tr, scale_moment="variance",
                                       asymmetry=False, innov_mode="gaussian", refine_drift=False)
        p_gL1 = crd.estimate_common(X_tr, R_tr, K=K, floors=floors_tr, scale_moment="meta",
                                    asymmetry=False, innov_mode="gaussian", refine_drift=False,
                                    fit_gamma_L=False)
        # Set gamma_L=1.0 cleanly for M_P4_gL1 (variance-conserving: s_vol kept, lasting scaled by v^1)
        p_gL1.gamma_L = 1.0

        # Estimate SV parameters STRICTLY on training prefix (zero lookahead!)
        sv_diag = svt.compute_volatility_acf_and_fit_sv(Xc_tr, pr_ord, K=K, step_h=1, min_fit_lag=2)
        svf = sv_diag["sv_fit"]
        s_stat = float(svf["s_stat"])
        s_dyn = float(svf["s_dyn"])
        rho_h = float(svf["rho_h"])
        sv_origin_params.append(dict(T0=T0, s_stat=s_stat, s_dyn=s_dyn, rho_h=rho_h,
                                     p4_cJ=round(float(p_jump.jump_c), 5), p4_s_vol=round(float(p_jump.s_vol), 4)))

        # Build forecasts (M=39 exact [x_(2), x_(38)] 90% interval!)
        M_ENS = 39
        hs_eval = sorted(hor_obs.keys())
        fc = {}
        for mname, pm in [("M_smooth", p_smooth), ("M_P4_jump", p_jump), ("M_P4_gL1", p_gL1)]:
            filt = crd.filter_endpoints(X_tr, R_tr, pm, floors_tr=floors_tr)
            fc[mname] = crd.forecast_endpoints(filt, pm, hs_eval, n_ens=M_ENS, seed=1000 + 100 * oi)

        # M_SV_clock uses p_smooth (ZERO jumps!) + dynamic Attention-Clock 2D Kalman filter!
        fc["M_SV_clock"] = svt.sv_filter_and_forecast(
            X_tr, R_tr, p_smooth, s_stat=s_stat, s_dyn=s_dyn, rho_h=rho_h,
            horizons=hs_eval, n_ens=M_ENS, seed=1000 + 100 * oi, gamma_L=1.0,
        )

        # Simple rank-bin climatology baseline (empirical changes within 8 log-rank bins of train)
        fc["rank_bin"] = {}
        rng_rb = np.random.default_rng(5000 + oi)
        last_X = np.where(np.isfinite(X_tr[-1]), X_tr[-1], np.nanmean(X_tr[-4:], axis=0))
        edges_rb = np.geomspace(1, N + 1, 9)
        rb_idx = np.clip(np.searchsorted(edges_rb, pr_ord, side="right") - 1, 0, 7)
        for h in hs_eval:
            ens_X = np.full((N, M_ENS), np.nan)
            ens_R = np.full((N, M_ENS), np.nan)
            if h < T0 - 2:
                dx_h = X_tr[h:] - X_tr[:-h]
                for b in range(8):
                    mb = rb_idx == b
                    pool = dx_h[:, mb][np.isfinite(dx_h[:, mb])]
                    if pool.size >= 50:
                        draws = pool[rng_rb.integers(0, pool.size, size=(int(mb.sum()), M_ENS))]
                        ens_X[mb] = last_X[mb, None] + draws
                # Compute simulated ranks
                for mm in range(M_ENS):
                    okm = np.flatnonzero(np.isfinite(ens_X[:, mm]))
                    if okm.size:
                        oo = okm[np.argsort(-ens_X[okm, mm], kind="stable")]
                        ens_R[oo, mm] = np.arange(1, oo.size + 1, dtype=float)
            fc["rank_bin"][h] = (ens_X, ens_R)

        # Score common cohort per horizon (only entities observed at target week & topK_mask!)
        for h in hs_eval:
            y_X, y_R = hor_obs[h]
            cohort = topK_mask & np.isfinite(y_X)
            for m in models:
                eX, eR = fc[m][h]
                cohort &= np.all(np.isfinite(eX), axis=1)
            if cohort.sum() < 100:
                continue
            yXc = y_X[cohort]
            yRc = np.log(np.maximum(y_R[cohort], 1.0))
            vgc = vol_group[cohort]
            hdc = head_mask[cohort]

            for m in models:
                eX, eR = fc[m][h]
                eXc = eX[cohort]
                eRc = np.log(np.maximum(np.where(np.isfinite(eR[cohort]), eR[cohort], N + 1.0), 1.0))
                cr = crps_ensemble(eXc, yXc)
                crr = crps_ensemble(eRc, yRc)
                es = np.sort(eXc, axis=1)
                # Exact M=39 90% interval: [x_(2), x_(38)] = indices 1 and 37!
                cov = (yXc >= es[:, 1]) & (yXc <= es[:, 37])

                agg[m][str(h)]["crps"].append(float(np.nanmean(cr)))
                agg[m][str(h)]["logR_crps"].append(float(np.nanmean(crr)))
                agg[m][str(h)]["cov90"].append(float(np.mean(cov)))
                if (vgc == 0).sum() >= 30:
                    agg[m][str(h)]["cov90_low"].append(float(np.mean(cov[vgc == 0])))
                    agg[m][str(h)]["crps_low"].append(float(np.nanmean(cr[vgc == 0])))
                if (vgc == 2).sum() >= 30:
                    agg[m][str(h)]["cov90_high"].append(float(np.mean(cov[vgc == 2])))
                    agg[m][str(h)]["crps_high"].append(float(np.nanmean(cr[vgc == 2])))
                if hdc.sum() >= 15:
                    agg[m][str(h)]["crps_head"].append(float(np.nanmean(cr[hdc])))

                if h >= 13 and m in tail_check:
                    # Forecast change tail ratio Var/IQR^2 (mean across ensemble draws)
                    dx_f = eXc - np.nanmedian(eXc, axis=1, keepdims=True)
                    dx_emp = yXc - np.nanmedian(eXc, axis=1)
                    tail_check[m][str(h)].append(dict(
                        sim=round(svt.tail_ratio_var_iqr(dx_f.ravel()), 4),
                        emp=round(svt.tail_ratio_var_iqr(dx_emp), 4),
                    ))

    # Summarize across origins
    summary = {}
    for m in models:
        summary[m] = {}
        for h in horizons:
            d = agg[m][str(h)]
            if not d["crps"]:
                continue
            c_lo = float(np.mean(d["cov90_low"])) if d["cov90_low"] else np.nan
            c_hi = float(np.mean(d["cov90_high"])) if d["cov90_high"] else np.nan
            summary[m][str(h)] = dict(
                crps=round(float(np.mean(d["crps"])), 5),
                logR_crps=round(float(np.mean(d["logR_crps"])), 5),
                cov90=round(float(np.mean(d["cov90"])), 4),
                cov90_low=round(c_lo, 4) if np.isfinite(c_lo) else None,
                cov90_high=round(c_hi, 4) if np.isfinite(c_hi) else None,
                tilt_low_minus_high_pp=round(100.0 * (c_lo - c_hi), 2) if (np.isfinite(c_lo) and np.isfinite(c_hi)) else None,
                crps_low=round(float(np.mean(d["crps_low"])), 5) if d["crps_low"] else None,
                crps_high=round(float(np.mean(d["crps_high"])), 5) if d["crps_high"] else None,
                crps_head=round(float(np.mean(d["crps_head"])), 5) if d["crps_head"] else None,
                n_origins=len(d["crps"]),
            )
    return dict(horizons=horizons, origins=origins, sv_origin_params=sv_origin_params,
                scores=summary, tail_check=tail_check)


def run_panel(name: str) -> dict:
    t0 = time.time()
    print(f"\n================ {name} ================", flush=True)
    df, K, count_col, is_ext = load_panel_df(name)
    full = build_matrix(df, K=K, buffer_mult=4, count_col=count_col)
    X, R, C_item, pr_ord = full["X"], full["R"], full["C_item"], full["pr_ord"]
    pmean = crd._top_k_center(X, R, K)
    Xc = X - pmean

    # Full-panel stylized facts
    tail = svt.compute_tail_and_within_diagnostics(Xc, pr_ord, K)
    acf = svt.compute_volatility_acf_and_fit_sv(Xc, pr_ord, K, step_h=1, min_fit_lag=2)
    exits = compute_overtaking_exits(R, K)
    bnd = compute_boundary_crossing_ratio(X, R, K, block=13 if full["T"] >= 60 else 7)
    turn = compute_rank_turnover_profile(X, K, block=26 if full["T"] >= 52 else 13)
    pa = compute_portfolio_and_asymmetry(X, C_item, pr_ord, K)

    # Anti-HN Intake Volume Gate check
    v1 = tail["var_h"][0] if tail["var_h"] else np.nan
    v_last = tail["var_h"][-1] if tail["var_h"] else np.nan
    v_growth = float(v_last / v1) if (v1 and v_last and v1 > 1e-8) else np.nan
    intake = dict(
        T=full["T"], N=full["N"], K=K,
        date_range=[full["full_df_min_date"], full["full_df_max_date"]],
        raw_med_at_K=round(full["raw_med_at_K"], 2) if np.isfinite(full["raw_med_at_K"]) else None,
        raw_med_items_at_halfK=round(full["raw_med_items_at_halfK"], 2) if np.isfinite(full["raw_med_items_at_halfK"]) else None,
        var_growth_ratio=round(v_growth, 2) if np.isfinite(v_growth) else None,
    )

    print(f"  Intake: T={intake['T']}w, K={K}, med@K={intake['raw_med_at_K']}, V_last/V_1={intake['var_growth_ratio']}x")
    print(f"  Exits: wk={exits['weekly_exit_rate']:.4f}, imm+ret={exits['imm_plus_ret_share']:.3f} | Bnd={bnd['pooled_ratio']} | r1={turn.get('r1_weekly_churn')}")
    print(f"  Tail Var/IQR^2 raw:    {dict(zip(tail['horizons'], tail['var_iqr_raw']))}")
    print(f"  Tail Var/IQR^2 within: {dict(zip(tail['horizons'], tail['var_iqr_within_oob']))}")
    print(f"  SV Fit: s_stat={acf['sv_fit']['s_stat']}, s_dyn={acf['sv_fit']['s_dyn']}, rho={acf['sv_fit']['rho_h']} (hl={acf['sv_fit']['half_life_w']}w, dyn={acf['sv_fit']['dyn_share']}, R2={acf['sv_fit']['fit_r2']})")
    print(f"  ACF |r|: lag1={acf['c_abs'][0] if acf['c_abs'] else None}, lag4={acf['c_abs'][3] if len(acf['c_abs'])>3 else None}, split_half={acf['split_half_ratio']}x (r={acf['split_half_corr']})")
    if pa:
        print(f"  Portfolio/Asym/Head: {pa}", flush=True)

    # Rolling-origin 4-model evaluation
    g2 = eval_models_rolling_origins(name, df, K=K, is_ext=is_ext)
    print(f"  Rolling-origin X-CRPS & Tilt (low - high cov90, pp):")
    for h in g2["horizons"]:
        hs = str(h)
        row = []
        for m in ("M_smooth", "M_P4_jump", "M_P4_gL1", "M_SV_clock"):
            sc = g2["scores"][m].get(hs)
            if sc:
                row.append(f"{m}:{sc['crps']:.4f}(c={sc['cov90']:.3f},t={sc['tilt_low_minus_high_pp']}pp)")
        print(f"    h={h:2d}: " + " | ".join(row), flush=True)

    res = dict(
        name=name, is_external=is_ext, intake=intake,
        exits=exits, boundary=bnd, turnover=turn, tail=tail,
        acf_sv=acf, portfolio_asym=pa, forecast=g2,
        elapsed_s=round(time.time() - t0, 1),
    )
    out_p = HERE / "outputs" / f"exp2_{name}.json"
    out_p.write_text(json.dumps(res, indent=2))
    print(f"  Saved {out_p} ({res['elapsed_s']}s)", flush=True)
    return res


def main():
    names = sys.argv[1:] or ["facebook_cutdown", "instagram_hm", "reddit_2024"]
    for n in names:
        run_panel(n)


if __name__ == "__main__":
    main()
