#!/usr/bin/env python3
"""POST HOC diagnostics on Hacker News, run AFTER the single registered pass (2026-12-17).

Nothing here re-scores a registered item; every result is exploratory (HN is DEVELOPMENT
from the moment the registered pass finished). Questions:

  D1. Gate v1 decomposition: which moments drive the 0/5 failure (per-moment relative error
      for persistence, S2, S3 over the five splits), and the relative error recomputed
      without coll1 (labelled post hoc, not a gate verdict).
  D2. Lasting dynamics: does within-domain log-activity diffuse (variogram keeps growing with
      lag) or revert to a home (variogram plateaus)?  Same statistic on reddit_submissions_long
      for contrast when its lean cache is readable.
  D3. Why the frozen harness returns NaN for head share and boundary ratio: entities meeting the
      block-presence rule per block.
  D4. Leader stability and the law of large numbers: noise of weekly log-points against stories
      per week, the top-10 domains by permanent rank (hostnames are printed here only).
"""
import json
import sys
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
PANEL = ROOT / "data/raw/hn_derived_2018-12_2022-12"
OUT = HERE / "out"

full = dict(np.load(PANEL / "hn_panel_full.npz", allow_pickle=True))
lng = dict(np.load(PANEL / "hn_weekly_long.npz"))
doms = json.loads((PANEL / "hn_domains.json").read_text())
res = json.loads((OUT / "hn_results.json").read_text())
X, R, C = full["X"].astype(float), full["R"].astype(float), full["C"].astype(float)
K = int(full["K"])
T, N = X.shape
rperm = full["rperm"].astype(float)
member_dom = full["member_dom"]
out = {}

# ---------------------------------------------------------------- D1 gate decomposition
e5 = res["E5"]
mom = ["dRank1", "dRank4", "dRank13", "coll1", "coll5", "coll20"]
d1 = {}
for arm, key in (("persistence", "err_vec_base"), ("S2", "err_vec_s2"), ("S3", "err_vec_s3")):
    per = np.array([[s[key].get(m, np.nan) for m in mom] for s in e5["splits"]])
    d1[arm] = dict(mean_by_moment={m: float(np.nanmean(per[:, j])) for j, m in enumerate(mom)},
                   rel_with_all=[float(np.nanmean(r)) for r in per],
                   rel_without_coll1=[float(np.nanmean(np.delete(r, 3))) for r in per])
emp_coll1 = [s["em"]["coll1"] for s in e5["splits"]]
d1["emp_coll1_by_split"] = emp_coll1
d1["sim_coll1_S2_by_split"] = [s["sm2"]["coll1"] for s in e5["splits"]]
d1["base_coll1_by_split"] = [s["bm"]["coll1"] for s in e5["splits"]]
w = [int(a < b) for a, b in zip(d1["S2"]["rel_without_coll1"], d1["persistence"]["rel_without_coll1"])]
d1["S2_wins_without_coll1"] = int(sum(w))
w3 = [int(a < b) for a, b in zip(d1["S3"]["rel_without_coll1"], d1["persistence"]["rel_without_coll1"])]
d1["S3_wins_without_coll1"] = int(sum(w3))
out["D1_gate_decomposition"] = d1

# ---------------------------------------------------------------- D2 variogram: diffusion or home?
def variogram(X, R, K, rperm, lags, pres_min=0.5):
    T, N = X.shape
    inK = (rperm <= K)
    pres = np.mean(np.isfinite(X), axis=0)
    keep = inK & (pres >= pres_min)
    Xk = X[:, keep]
    med = np.nanmedian(np.where(np.isfinite(R[:, keep]) & (R[:, keep] <= K), Xk, np.nan), axis=1)
    Z = Xk - med[:, None]
    outv = {}
    for h in lags:
        if h >= T:
            continue
        d = Z[h:] - Z[:-h]
        d = d[np.isfinite(d)]
        q75, q25 = np.percentile(d, [75, 25])
        outv[str(h)] = dict(ms=float(np.mean(d ** 2)), robust=float(((q75 - q25) / 1.349) ** 2), n=int(d.size))
    return outv, int(keep.sum())


lags = [1, 2, 4, 8, 13, 26, 39, 52, 78, 104, 130]
vg, n_keep = variogram(X, R, K, rperm, lags)
out["D2_variogram_hn"] = dict(n_entities=n_keep, lags=vg)
dev = Path("/Users/hindman/.gemini/antigravity/brain/ce72fa6c-1e11-45f7-b5a4-535d19417227/scratch/panel_cache")
for pn in ("reddit_submissions_long", "reddit_comments_ext", "facebook_a"):
    f = dev / f"{pn}.npz"
    if not f.exists():
        cands = sorted(dev.glob(f"*{pn}*.npz")) if dev.exists() else []
        f = cands[0] if cands else None
    if f is None:
        out[f"D2_variogram_{pn}"] = "lean cache not found"
        continue
    z = dict(np.load(f, allow_pickle=True))
    Xd = z.get("X")
    Rd = z.get("R")
    Kd = int(z["K"]) if "K" in z else None
    if Xd is None or Rd is None or Kd is None:
        out[f"D2_variogram_{pn}"] = f"keys {list(z.keys())[:12]}"
        continue
    Xd = Xd.astype(float)
    Rd = Rd.astype(float)
    rp = z["rperm"].astype(float)
    v, nk = variogram(Xd, Rd, Kd, rp, [l for l in lags if l < Xd.shape[0]])
    out[f"D2_variogram_{pn}"] = dict(n_entities=nk, K=Kd, T=int(Xd.shape[0]), lags=v, file=str(f.name))

# ---------------------------------------------------------------- D3 why NaN in the harness
block = 52
nb = T // block
start = T - nb * block
cnt = []
for b in range(nb):
    sl = slice(start + b * block, start + (b + 1) * block)
    pres_b = np.mean(np.isfinite(X[sl]), axis=0)
    cnt.append(dict(block=b, n_pres_ge_075=int(np.sum(pres_b >= 0.75)), n_pres_ge_050=int(np.sum(pres_b >= 0.5))))
out["D3_block_presence"] = dict(K=K, block=block, counts=cnt)

# ---------------------------------------------------------------- D4 leader stability, LLN
order = np.argsort(rperm)
top = []
for j in order[:10]:
    x = X[:, j]
    c = C[:, j]
    ok = np.isfinite(x)
    # weekly noise: deviation from a centred 13-week running median
    xm = np.array([np.nanmedian(x[max(0, t - 6):t + 7]) for t in range(T)])
    dev_ = (x - xm)[ok]
    top.append(dict(perm_rank=int(rperm[j]), domain=doms[int(member_dom[j])] if isinstance(doms, list) else str(member_dom[j]),
                    presence=float(ok.mean()), weeks_at_1=int(np.sum(R[:, j] == 1)),
                    median_stories_per_week=float(np.nanmedian(np.where(ok, c, np.nan))),
                    mean_X=float(np.nanmean(x)), sd_dev_from_runmed13=float(np.std(dev_))))
out["D4_top10"] = top
# noise vs stories per week, all inside-K entities with presence >= 0.5
pres = np.mean(np.isfinite(X), axis=0)
keep = np.flatnonzero((rperm <= K) & (pres >= 0.5))
rows = []
for j in keep:
    x = X[:, j]
    ok = np.isfinite(x)
    xm = np.array([np.nanmedian(x[max(0, t - 6):t + 7]) for t in range(T)])
    rows.append((np.nanmedian(np.where(ok, C[:, j], np.nan)), np.std((x - xm)[ok]), rperm[j]))
rows = np.array(rows)
bins = [1, 2, 3, 5, 8, 13, 21, 1e9]
lln = []
for lo, hi in zip(bins[:-1], bins[1:]):
    m = (rows[:, 0] >= lo) & (rows[:, 0] < hi)
    if m.sum() >= 3:
        lln.append(dict(stories_lo=lo, stories_hi=hi, n=int(m.sum()), median_noise_sd=float(np.median(rows[m, 1])),
                        median_perm_rank=float(np.median(rows[m, 2]))))
slope = np.polyfit(np.log(np.maximum(rows[:, 0], 1)), np.log(rows[:, 1]), 1)[0]
out["D4_noise_vs_stories"] = dict(bins=lln, loglog_slope=float(slope), n=int(len(rows)),
                                  note="independent stories would give slope -0.5 for the SD of the log of a sum")
# gap between #1 and #2 in X relative to the noise
xs = np.sort(np.where(np.isfinite(X), X, -np.inf), axis=1)[:, ::-1]
gap12 = xs[:, 0] - xs[:, 1]
out["D4_gap_1_2"] = dict(median=float(np.median(gap12)), q10=float(np.quantile(gap12, 0.1)), q90=float(np.quantile(gap12, 0.9)))

(OUT / "hn_posthoc.json").write_text(json.dumps(out, indent=1, default=float))
print(json.dumps(out, indent=1, default=float)[:12000])
