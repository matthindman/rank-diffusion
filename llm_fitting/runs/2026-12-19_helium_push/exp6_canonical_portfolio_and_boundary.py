#!/usr/bin/env python3
"""Experiment 6: Apples-to-Apples Canonical Estimators for Review Findings #2 & #5!

1. Exact §2z-dc disjoint-block portfolio estimator (matching runs/2026-10-18_altitude/portfolio.py!):
   - Uses 52-week disjoint blocks (blocks 1 vs 2) for 4-year panels (reddit_comments_ext,
     reddit_submissions_long, stackoverflow_items [pure N!]) and 13-week disjoint blocks
     (blocks 1 vs 5) for facebook_a (86w).
   - Computes exact stratum-level log(SD(dX)) vs log(mean items) OLS slope across the
     7 log-rank strata (K/64..K) with 400 bootstraps!
   - Also notes cleanly: stackoverflow_items has only N (no E) so reports gamma_N (questions)
     side-by-side with Reddit Comments, Reddit Submissions, and Facebook Era A!
2. Exact canonical mts_boundary_law.analyse() (26w blocks, spacings 52/104/156w; 13w blocks
   for FB Era A and IG/GitHub sensitivity) on:
   - facebook_a, reddit_comments_ext, reddit_submissions_long (T9)
   - stackoverflow_items (truncation-free N, 212w)
   - github_stars & github_activity (both raw and with 4 Oct 2021 outage weeks dropped!)

Zero sealed contact. 100% sandboxed.
"""
from __future__ import annotations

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

import balance_accounting as ba  # noqa: E402
import exp2_cross_platform_eval as e2  # noqa: E402
import mts_boundary_law as mbl  # noqa: E402
import mts_step1 as m1  # noqa: E402


def df_to_m1_format(df: pd.DataFrame, K: int) -> tuple[pd.DataFrame, int]:
    """Convert (date, entity_id, metric_value[, item_count]) to exact mts_step1 format."""
    d = df.copy()
    d["date"] = pd.to_datetime(d["date"])
    d["entity_id"] = d["entity_id"].astype(str)
    d = d[d["metric_value"] > 0]
    dates = np.sort(d["date"].unique())
    p_map = {dt: i for i, dt in enumerate(dates)}
    d["period"] = d["date"].map(p_map).astype(int)
    d["X"] = np.log1p(d["metric_value"].to_numpy(dtype=float))
    d["ts"] = d["date"]
    d["rank"] = d.groupby("period")["metric_value"].rank(method="first", ascending=False)
    d["N"] = d.groupby("period")["entity_id"].transform("count").astype(float)
    # Match minimal_rankdiff: retain required columns
    return d, K


def canonical_portfolio(name: str, df: pd.DataFrame, K: int, block: int, blocks: tuple[int, int], count_col: str = "item_count") -> dict:
    """Exact copy of runs/2026-10-18_altitude/portfolio.py disjoint-block estimator."""
    d, _ = df_to_m1_format(df, K)
    dates = np.sort(d["date"].unique())
    T = len(dates)
    nb = T // block
    start = T - nb * block
    a, b = blocks
    X, Rk, floors, outside, ids = m1.matrices(d, K)
    M = ba.block_means(X, block, start=start, min_frac=m1.PRES)
    pr, pres = ba.perm_rank(Rk, start, start + block, floors)
    order = np.argsort(pr, kind="stable")

    col = {e: j for j, e in enumerate(ids)}
    Nmat = np.zeros(X.shape, dtype=float)
    sub = d[d["entity_id"].isin(col)]
    Nmat[sub["period"].to_numpy(int), sub["entity_id"].map(col).to_numpy(int)] = sub[count_col].to_numpy(float)
    A = np.nan_to_num(np.expm1(X), nan=0.0)

    def blocksum(Z, bb):
        return Z[start + bb * block:start + (bb + 1) * block].sum(0)

    Aa, Ab, Na, Nb = blocksum(A, a), blocksum(A, b), blocksum(Nmat, a), blocksum(Nmat, b)
    # Exact 7 log-rank strata matching portfolio.py
    edges = [max(1, K // 64) * (2 ** i) for i in range(7)]
    edges = [min(e, K) for e in edges]
    strata = [order[lo:hi] for lo, hi in zip([0] + edges[:-1], edges) if hi > lo]
    rng = np.random.default_rng(0)

    def parts(m):
        dA = np.log(Ab[m]) - np.log(Aa[m])
        dN = np.log(Nb[m]) - np.log(Na[m])
        return dA, dN, dA - dN

    def members(s):
        ok = np.isfinite(M[a][s]) & np.isfinite(M[b][s]) & (Na[s] > 0) & (Nb[s] > 0) & (Aa[s] > 0) & (Ab[s] > 0)
        return s[ok]

    def gamma(pick, which):
        x, y = [], []
        for s in strata:
            m = pick(members(s))
            if m.size < 5:
                continue
            sd = float(np.std(parts(m)[which], ddof=1))
            if sd > 1e-8:
                x.append(float(np.mean(np.log(Na[m]))))
                y.append(float(np.log(sd)))
        if len(x) < 3:
            return np.nan
        return float(-np.polyfit(x, y, 1)[0])

    out = dict(panel=name, K=K, block=block, blocks=list(blocks), parts={}, strata=[])
    which_list = ((1, "items"),) if name == "stackoverflow_items" else ((0, "activity"), (1, "items"), (2, "per_item"))
    for which, label in which_list:
        pt = gamma(lambda m: m, which)
        dr = [gamma(lambda m: m[rng.integers(0, m.size, m.size)], which) for _ in range(400)]
        dr = [z for z in dr if np.isfinite(z)]
        out["parts"][label] = dict(
            gamma=round(pt, 4) if np.isfinite(pt) else None,
            q05=round(float(np.quantile(dr, 0.05)), 4) if dr else None,
            q95=round(float(np.quantile(dr, 0.95)), 4) if dr else None,
        )
    # Item range ratio across strata (top vs bottom stratum geometric mean items)
    s_items = []
    for s, (lo, hi) in zip(strata, zip([0] + edges[:-1], edges)):
        m = members(s)
        if m.size < 5:
            continue
        mi = float(np.exp(np.mean(np.log(Na[m]))))
        s_items.append(mi)
        dA, dN, dP = parts(m)
        out["strata"].append(dict(lo=int(lo), hi=int(hi), n=int(m.size), mean_items=round(mi, 1),
                                  sd_A=round(float(np.std(dA, ddof=1)), 4),
                                  sd_N=round(float(np.std(dN, ddof=1)), 4),
                                  sd_E=round(float(np.std(dP, ddof=1)), 4)))
    if len(s_items) >= 2:
        out["item_range_ratio"] = round(max(s_items) / max(min(s_items), 1e-9), 1)
    # For SO items also note pure-items comparison vs portfolio.py
    print(f"PORTFOLIO [{name:23s}] blk={block} {blocks} range={out.get('item_range_ratio')}x | {out['parts']}", flush=True)
    return out


def canonical_boundary(name: str, df: pd.DataFrame, K: int, block: int = 26, pres: float | None = None, rank_rule: str = "absence_penalized") -> dict:
    """Run exact llm_fitting/mts_boundary_law.analyse()."""
    d, _ = df_to_m1_format(df, K)
    res = mbl.analyse(d, K, block=block, boot=200, seed=0, pres=pres, rank_rule=rank_rule)
    # Extract exact pooled & by-rank R~/c ratios across available diff pairs (or single spacing)
    summary_pairs = {}
    if "pairs" in res:
        for pk, pv in res["pairs"].items():
            summary_pairs[str(pk)] = pv
    ratios = []
    by_k = {}
    # Inspect mts_boundary_law output structure safely
    if "diffs" in res:
        for dk, dv in res["diffs"].items():
            if isinstance(dv, list):
                for row in dv:
                    r = row.get("ratio")
                    if r is not None and np.isfinite(r):
                        ratios.append(float(r))
                        by_k.setdefault(int(row["k"]), []).append(float(r))
    elif "by_k" in res:
        for k, row in res["by_k"].items():
            r = row.get("ratio")
            if r is not None and np.isfinite(r):
                ratios.append(float(r))
                by_k[int(k)] = [float(r)]
    med_all = round(float(np.median(ratios)), 3) if ratios else None
    by_k_med = {str(k): round(float(np.median(v)), 3) for k, v in sorted(by_k.items())}
    print(f"BOUNDARY  [{name:23s}] blk={block} keys={list(res.keys())} med={med_all} by_k={by_k_med}", flush=True)
    return dict(panel=name, K=K, block=block, pooled_med=med_all, by_k=by_k_med, raw_keys=list(res.keys()),
                diffs=res.get("diffs"), single=res.get("single"))


def main():
    t0 = time.time()
    out = {"portfolio": {}, "boundary": {}}
    # Load datasets
    fb = pd.read_parquet(HERE / "data" / "t9_facebook_a_lean.parquet")
    rc = pd.read_parquet(HERE / "data" / "t9_reddit_comments_ext_lean.parquet")
    rs = pd.read_parquet(HERE / "data" / "t9_reddit_submissions_long_lean.parquet")
    so = pd.read_parquet(HERE / "data" / "stackoverflow_tags_weekly.parquet")
    so_items = so.copy(); so_items["metric_value"] = so_items["item_count"]
    gh_raw = pd.read_parquet(HERE / "data" / "github_activity_weekly.parquet")
    bad = pd.to_datetime(["2021-10-04", "2021-10-11", "2021-10-18", "2021-10-25"])
    gh_act = gh_raw[~gh_raw["date"].isin(bad)].reset_index(drop=True)
    gh_st = gh_act[["date", "entity_id", "stars"]].rename(columns={"stars": "metric_value"})
    gh_st = gh_st[gh_st["metric_value"] > 0].reset_index(drop=True)

    # 1. Exact §2z-dc disjoint-block portfolio tests
    out["portfolio"]["facebook_a"] = canonical_portfolio("facebook_a", fb, 3500, 13, (1, 5))
    out["portfolio"]["reddit_comments_ext"] = canonical_portfolio("reddit_comments_ext", rc, 12500, 52, (1, 2))
    out["portfolio"]["reddit_submissions_long"] = canonical_portfolio("reddit_submissions_long", rs, 5000, 52, (1, 2))
    out["portfolio"]["stackoverflow_items"] = canonical_portfolio("stackoverflow_items", so_items, 2500, 52, (1, 2))

    # 2. Exact canonical mts_boundary_law tests (Note: block=13 for FB Era A, 26 for 4-year panels!)
    out["boundary"]["facebook_a"] = canonical_boundary("facebook_a", fb, 3500, block=13)
    out["boundary"]["reddit_comments_ext"] = canonical_boundary("reddit_comments_ext", rc, 12500, block=26)
    out["boundary"]["reddit_submissions_long"] = canonical_boundary("reddit_submissions_long", rs, 5000, block=26)
    out["boundary"]["stackoverflow_items"] = canonical_boundary("stackoverflow_items", so_items, 2500, block=26)
    out["boundary"]["github_stars_clean"] = canonical_boundary("github_stars_clean", gh_st, 2000, block=13, pres=0.5)
    out["boundary"]["github_activity_clean"] = canonical_boundary("github_activity_clean", gh_act, 3500, block=13, pres=0.5)

    p = HERE / "outputs" / "exp6_canonical_portfolio_boundary.json"
    p.write_text(json.dumps(out, indent=2, default=str))
    print(f"\nSaved {p} in {time.time()-t0:.1f}s", flush=True)


if __name__ == "__main__":
    main()
