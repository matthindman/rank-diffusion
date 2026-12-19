#!/usr/bin/env python3
"""Exploratory (DEVELOPMENT data + Hacker News, now DEVELOPMENT): does an entity's passing noise
depend on its item volume beyond what its permanent rank already says?

Motivation (2026-12-17 Hacker News test, post hoc D4): the model's passing and observation
noise are functions of permanent rank only. On Hacker News the leader (about 250 stories a week)
is twice as quiet as its rank band, and the model swaps it 3-10x too often. If noise falls with
item volume at FIXED rank on the development panels too, the rank-only noise law is
mis-specified there as well, and a volume-dependent law is a mechanism candidate (not adopted).

Statistic (one code path for every panel):
  entities: absence-penalized permanent rank <= K, presence >= 0.5;
  passing deviation: X minus its centred 13-week running median (>= 7 present weeks);
  noise_i = robust SD (IQR/1.349) of the deviation; n_i = median weekly item count when present.
  (a) OLS log noise ~ log n + log rank (+ intercept), with a bootstrap over entities;
  (b) the same slope within rank deciles (median over deciles);
  (c) leader check: noise of the rank-1-most-often entity vs the median of permanent ranks 2-20.
Prediction written before running (Claude Opus 5.5, 21:40 JST): the partial slope on log n is
negative on every panel (count noise averages out), magnitude 0.1-0.3, i.e. smaller than the
-0.5 of independent items, because items are correlated within entity-weeks.
"""
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

CACHE = Path("/Users/hindman/.gemini/antigravity/brain/ce72fa6c-1e11-45f7-b5a4-535d19417227/scratch/panel_cache")
HN = Path(__file__).resolve().parents[4] / "data/raw/hn_derived_2018-12_2022-12/hn_panel_full.npz"
OUT = Path(__file__).resolve().parent
rng = np.random.default_rng(20261217)


def load(pn):
    if pn == "hacker_news_domains":
        z = dict(np.load(HN, allow_pickle=True))
    else:
        z = dict(np.load(CACHE / f"{pn}.npz", allow_pickle=True))
    return z["X"].astype(float), z["R"].astype(float), z["C"].astype(float), z["rperm"].astype(float), int(z["K"])


def analyse(pn):
    X, R, C, rperm, K = load(pn)
    T, N = X.shape
    pres = np.mean(np.isfinite(X), axis=0)
    keep = np.flatnonzero((rperm <= K) & (pres >= 0.5))
    Xk = pd.DataFrame(X[:, keep])
    rm = Xk.rolling(13, center=True, min_periods=7).median().to_numpy()
    dev = X[:, keep] - rm
    q75 = np.nanpercentile(dev, 75, axis=0)
    q25 = np.nanpercentile(dev, 25, axis=0)
    noise = (q75 - q25) / 1.349
    Ck = np.where(np.isfinite(X[:, keep]), C[:, keep], np.nan)
    n_med = np.nanmedian(Ck, axis=0)
    ok = np.isfinite(noise) & (noise > 0) & np.isfinite(n_med) & (n_med > 0)
    ln, lr, lz = np.log(noise[ok]), np.log(rperm[keep][ok]), np.log(n_med[ok])
    A = np.column_stack([np.ones(ok.sum()), lz, lr])
    beta = np.linalg.lstsq(A, ln, rcond=None)[0]
    boots = []
    idx = np.arange(ok.sum())
    for _ in range(400):
        b = rng.choice(idx, idx.size)
        boots.append(np.linalg.lstsq(A[b], ln[b], rcond=None)[0][1])
    slope_n_only = np.polyfit(lz, ln, 1)[0]
    slope_r_only = np.polyfit(lr, ln, 1)[0]
    r2_full = 1 - np.sum((ln - A @ beta) ** 2) / np.sum((ln - ln.mean()) ** 2)
    A_r = np.column_stack([np.ones(ok.sum()), lr])
    b_r = np.linalg.lstsq(A_r, ln, rcond=None)[0]
    r2_rank = 1 - np.sum((ln - A_r @ b_r) ** 2) / np.sum((ln - ln.mean()) ** 2)
    # within rank deciles
    dec = np.quantile(lr, np.linspace(0, 1, 11))
    within = []
    for lo, hi in zip(dec[:-1], dec[1:]):
        m = (lr >= lo) & (lr <= hi)
        if m.sum() >= 20 and np.std(lz[m]) > 0:
            within.append(dict(n=int(m.sum()), slope=float(np.polyfit(lz[m], ln[m], 1)[0]),
                               sd_log_items=float(np.std(lz[m])), median_rank=float(np.exp(np.median(lr[m])))))
    # leader
    occ = np.array([np.flatnonzero(R[t] == 1)[0] if np.any(R[t] == 1) else -1 for t in range(T)])
    v, c = np.unique(occ[occ >= 0], return_counts=True)
    lead = int(v[np.argmax(c)])
    pos = {j: i for i, j in enumerate(keep)}
    lead_noise = float(noise[pos[lead]]) if lead in pos else None
    peers = [pos[j] for j in keep if 2 <= rperm[j] <= 20 and j != lead]
    peer_noise = float(np.nanmedian(noise[peers])) if peers else None
    return dict(panel=pn, K=K, T=T, n_entities=int(ok.sum()),
                partial_slope_log_items=float(beta[1]), partial_slope_ci90=[float(np.percentile(boots, 5)), float(np.percentile(boots, 95))],
                partial_slope_log_rank=float(beta[2]), slope_items_only=float(slope_n_only), slope_rank_only=float(slope_r_only),
                r2_rank_only=float(r2_rank), r2_rank_and_items=float(r2_full),
                within_decile_median_slope=float(np.median([w["slope"] for w in within])) if within else None,
                within_deciles=within, leader_weeks_at_1=int(c.max()), leader_noise=lead_noise,
                leader_median_items=float(n_med[pos[lead]]) if lead in pos else None,
                peers_2_20_median_noise=peer_noise,
                peers_2_20_median_items=float(np.nanmedian(n_med[peers])) if peers else None)


res = {}
for pn in sys.argv[1:] or ["facebook_a", "reddit_submissions_long", "reddit_comments_ext", "hacker_news_domains"]:
    r = analyse(pn)
    res[pn] = r
    print(f"{pn:26s} n={r['n_entities']:6d} partial slope log-items {r['partial_slope_log_items']:+.3f} "
          f"[{r['partial_slope_ci90'][0]:+.3f},{r['partial_slope_ci90'][1]:+.3f}] | log-rank {r['partial_slope_log_rank']:+.3f} | "
          f"within-decile {(r['within_decile_median_slope'] if r['within_decile_median_slope'] is not None else float('nan')):+.3f} | R2 rank {r['r2_rank_only']:.3f} -> +items {r['r2_rank_and_items']:.3f} | "
          f"leader {r['leader_weeks_at_1']}wk noise {r['leader_noise']} items {r['leader_median_items']} vs peers {r['peers_2_20_median_noise']} items {r['peers_2_20_median_items']}",
          flush=True)
(OUT / "volume_noise_results.json").write_text(json.dumps(res, indent=1))
