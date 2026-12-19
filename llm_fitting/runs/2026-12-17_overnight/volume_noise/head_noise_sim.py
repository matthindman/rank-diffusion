#!/usr/bin/env python3
"""Exploratory (DEVELOPMENT): is P4's head-share overshoot a noise problem or a level problem?

P4 puts too much of the top-K's activity in its top K/64 on every development panel
(Suite B, §2z-ed: FB 0.270 vs 0.229, RC 0.613 vs 0.506, RS 0.499 vs 0.356). Head share is
an arithmetic level sum, so it grows with the variance of X (Jensen). The passing noise of
the model is a function of rank only, while the data's noise falls with item volume at fixed
rank (volume_noise.py), and the heads are high-volume. Two readings:
  NOISE: the model's head is noisier than the data's, and the excess variance inflates the sum.
         Then a 'denoised' head share (X replaced by its centred 13-week running median before
         summing) agrees between data and model much better than the raw share does.
  LEVEL: the model's head levels are too spread or too high. Then the denoised share overshoots
         as much as the raw share does.
Statistic per panel, data and 3 simulated P4 worlds (Suite A Goal 1 construction: full-panel
fit, deconvolved first-block ladder, refined drift, seeds 300-302):
  - passing-noise robust SD by permanent-rank band [1,K/64], (K/64,K/16], (K/16,K/4], (K/4,K];
  - head share of the last 52-week block (the harness's head_share via structure_stats_id_aware);
  - the same share computed from denoised X (own code, same block and same top sets).
Prediction (Claude Opus 5.5, 22:05 JST, before running): NOISE holds partly. The model's
head-band noise is >= 1.3x the data's on the Reddit panels, and the denoised overshoot is
less than half the raw overshoot on at least 2 of 3 panels.
"""
import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
HNP = HERE.parent / "hn_prospective"
sys.path.insert(0, str(HNP))
import hn_runner as hr  # noqa: E402  (frozen common_rankdiff fdaf0be first on the path; gold, rms, pfh)

cr, gold, rms, pfh = hr.cr, hr.gold, hr.rms, hr.pfh
N_SIM = 3


def bands_of(R, fl, K):
    Rf = np.where(np.isfinite(R), R, fl[:, None])
    order = np.argsort(Rf.mean(axis=0), kind="stable")
    band = np.full(R.shape[1], -1)
    edges = [0, K // 64, K // 16, K // 4, K]
    for b in range(4):
        band[order[edges[b]:edges[b + 1]]] = b
    return band


def passing_noise(X, band):
    df = pd.DataFrame(X)
    rm = df.rolling(13, center=True, min_periods=7).median().to_numpy()
    dev = X - rm
    out = []
    for b in range(4):
        d = dev[:, band == b]
        d = d[np.isfinite(d)]
        q75, q25 = np.percentile(d, [75, 25]) if d.size else (np.nan, np.nan)
        out.append(float((q75 - q25) / 1.349))
    return out, rm


def head_share_last_block(X, K, block, pres, Xsum=None):
    """Top sets from block means (as the harness does); the arithmetic share from Xsum (default X)."""
    T = X.shape[0]
    nb = T // block
    lo, hi = T - block, T
    M = gold.wmean(X, lo, hi, pres)
    top = gold._order_desc(M)
    if top.size < K:
        return np.nan
    S = X if Xsum is None else Xsum
    A = np.where(np.isfinite(S[lo:hi]), np.expm1(np.clip(S[lo:hi], 0.0, 45.0)), 0.0)
    return float(A[:, top[:K // 64]].sum() / max(A[:, top[:K]].sum(), 1.0))


def id_mask(X, ids):
    """Keep each column only in weeks where it holds its modal identity (no rebirth inside a series)."""
    if ids is None:
        return X
    Xm = X.copy()
    for j in range(X.shape[1]):
        v, c = np.unique(ids[:, j], return_counts=True)
        Xm[ids[:, j] != v[np.argmax(c)], j] = np.nan
    return Xm


def run(pn):
    cfg = gold.PANELS[pn]
    data, sb = gold.load_cached(pn)
    X = data["X"].astype(float)
    R = data["R"].astype(float)
    fl = data["floors"].astype(float)
    K = int(data["K"])
    T = X.shape[0]
    sbx = sb if cfg.get("spec_b") else None
    t0 = time.time()
    keep = ("M0_R6", "P4_m3_9sc")
    full_arms = list(pfh.ARMS)
    pfh.ARMS = [a for a in full_arms if a[0] in keep]
    fitted = pfh.fit_all_arms(X, R, K, floors=fl, spec_b=sbx)
    pfh.ARMS = full_arms
    p = fitted["P4_m3_9sc"]
    block, pres = cfg["block"], cfg["pres"]
    nb = T // block
    start = T - nb * block
    m_blk0 = gold.wmean(X, start, start + block, min(pres, 0.75))
    with np.errstate(all="ignore"):
        m_all = np.nanmean(X, axis=0)
    fill_v = float(np.nanmin(m_all))
    m_blk0 = np.where(np.isfinite(m_blk0), m_blk0, np.where(np.isfinite(m_all), m_all, fill_v))
    L0 = cr.deconvolve_starting_ladder(p, m_blk0, block=block, iters=5)
    dz, dg, _ = cr._refine_drift_smooth(p, L0)
    p = cr.replace(p, drift_z=dz, drift_g=dg)
    fit_s = time.time() - t0

    band = bands_of(R, fl, K)
    nz_d, rm_d = passing_noise(X, band)
    hs_d = head_share_last_block(X, K, block, pres)
    hs_dn = head_share_last_block(X, K, block, pres, Xsum=rm_d)
    sims = []
    for sd in range(N_SIM):
        Xs, Rs, ids = cr.simulate_common_panel(p, L0, T_sim=T, seed=300 + sd, apply_absence=True)
        Xs = Xs.astype(float)
        Rs = Rs.astype(float)
        st = rms.structure_stats_id_aware(Xs, Rs, K, cfg, ids=ids)
        Xm = id_mask(Xs, ids)
        fl_s = np.sum(np.isfinite(Rs), axis=1).astype(float) + 1.0
        b_s = bands_of(Rs, fl_s, K)
        nz_s, rm_s = passing_noise(Xm, b_s)
        sims.append(dict(noise=nz_s, head_share_harness=st["head_share"],
                         head_share_raw=head_share_last_block(Xs, K, block, pres),
                         head_share_denoised=head_share_last_block(Xm, K, block, pres, Xsum=rm_s)))
    agg = lambda k: [float(np.median([s[k][b] for s in sims])) for b in range(4)]  # noqa: E731
    med = lambda k: float(np.median([s[k] for s in sims]))  # noqa: E731
    res = dict(panel=pn, K=K, T=T, fit_sec=round(fit_s, 1),
               data=dict(noise_by_band=nz_d, head_share_raw=hs_d, head_share_denoised=hs_dn,
                         head_share_harness=gold.structure_stats(X, R, K, cfg)["head_share"]),
               p4=dict(noise_by_band=agg("noise"), head_share_harness=med("head_share_harness"),
                       head_share_raw=med("head_share_raw"), head_share_denoised=med("head_share_denoised")),
               p4_params=dict(phi=float(p.phi), a_xi=float(p.a_xi), b_xi=float(p.b_xi), a_obs=float(p.a_obs),
                              b_obs=float(p.b_obs), s_vol=float(p.s_vol), jump_lam=float(p.jump_lam),
                              jump_c=float(p.jump_c)),
               sims=sims)
    d, m = res["data"], res["p4"]
    print(f"{pn:24s} fit {fit_s:.0f}s | noise by band data {np.round(d['noise_by_band'], 3)} P4 {np.round(m['noise_by_band'], 3)} | "
          f"head share raw data {d['head_share_raw']:.3f} P4 {m['head_share_raw']:.3f} | denoised data {d['head_share_denoised']:.3f} "
          f"P4 {m['head_share_denoised']:.3f} | harness data {d['head_share_harness']:.3f} P4 {m['head_share_harness']:.3f}", flush=True)
    return res


out = {}
for pn in sys.argv[1:] or ["facebook_a", "reddit_submissions_long", "reddit_comments_ext"]:
    out[pn] = run(pn)
    (HERE / "head_noise_sim_results.json").write_text(json.dumps(out, indent=1, default=float))
