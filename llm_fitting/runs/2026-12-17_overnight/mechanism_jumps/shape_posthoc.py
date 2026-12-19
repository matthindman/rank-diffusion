#!/usr/bin/env python3
"""POST HOC (written 2026-12-17 ~21:20 JST, after the S5 rise/fall asymmetry was seen on data; not in
PREDICTIONS.md). The shape of big moves, on the same entity frame as the pre-registered statistics
(inside-K permanent-rank bands, presence >= 0.5, X minus the weekly top-K median).

A  retention of big moves on weekly levels and on 13-week means (dips shorter than a few weeks average
   out of the latter; R17's asymmetry statistic is built on 13-week means), h in {13, 52}, L = 52,
   selected by own-scale |z| > 3 and by the pooled top/bottom tenth of the band-week-demeaned change;
B  event study: fresh big 4-week moves (|z| > 4, no |z| > 2.5 in the 26 weeks before), the path of the
   band-week-demeaned level from 26 weeks before to 52 after, as a share of the move;
C  permanent-rank thirds: P0, S1 and retention by third;
D  absence near the low point of big moves (within 4 weeks), falls against rises against all moves;
E  calendar concentration: share of big moves in the 2% of weeks with the most of them.
Usable on simulated panels too (run with a world's X, R, floors, K)."""
from __future__ import annotations

import json
import sys
import warnings
from pathlib import Path

import numpy as np

import mech_lib as ml

warnings.simplefilter("ignore")
HERE = Path(__file__).resolve().parent


def band_week_demean_levels(es):
    Y = np.full_like(es["Xe"], np.nan)
    for b in np.unique(es["bands"]):
        sel = es["bands"] == b
        A = es["Xe"][:, sel]
        cnt = np.isfinite(A).sum(axis=1)
        mu = np.nanmean(A, axis=1, keepdims=True)
        B = A - mu
        B[cnt < 5] = np.nan
        Y[:, sel] = B
    return Y


def trailing_mean(A, w=13, min_n=7):
    T = A.shape[0]
    fin = np.isfinite(A)
    S = np.vstack([np.zeros((1, A.shape[1])), np.cumsum(np.where(fin, A, 0.0), axis=0)])
    C = np.vstack([np.zeros((1, A.shape[1])), np.cumsum(fin, axis=0)])
    out = np.full_like(A, np.nan)
    for t in range(w - 1, T):
        n = C[t + 1] - C[t + 1 - w]
        s = S[t + 1] - S[t + 1 - w]
        m = n >= min_n
        out[t, m] = s[m] / n[m]
    return out


def own_z(dm, h, min_vals=8):
    Th = dm.shape[0]
    absd = np.abs(dm)
    rows = np.arange(Th)
    zt = {}
    for t in range(0, Th, h):
        m = np.abs(rows - t) >= h
        if m.sum() < min_vals:
            continue
        sub = absd[m]
        cnt = np.isfinite(sub).sum(axis=0)
        sc = np.nanmedian(sub, axis=0) / ml.MAD_SD
        z = dm[t] / sc
        z[~((cnt >= min_vals) & np.isfinite(sc) & (sc > 1e-8))] = np.nan
        zt[t] = z
    return zt


def _slope(d, D, sel, nmin=15):
    if sel.sum() < nmin:
        return float("nan")
    return float(np.sum(d[sel] * D[sel]) / np.sum(d[sel] * d[sel]))


def retention(es, h, L, zcut=3.0, min_vals=8):
    """slopes of the demeaned change t -> t+h+L on the demeaned change t -> t+h, non-overlapping t."""
    T = es["Xe"].shape[0]
    if h + L >= T - 1:
        return None
    dm, _ = ml.demeaned_increments(es, h)
    dL, _ = ml.demeaned_increments(es, h + L)
    zt = own_z(dm, h, min_vals=min_vals)
    ds, Ds, zs = [], [], []
    for t in range(0, dL.shape[0], h):
        ok = np.isfinite(dm[t]) & np.isfinite(dL[t])
        z = zt.get(t)
        zz = np.full(dm.shape[1], np.nan) if z is None else z
        ds.append(dm[t][ok]); Ds.append(dL[t][ok]); zs.append(zz[ok])
    if not ds:
        return None
    d, D, z = np.concatenate(ds), np.concatenate(Ds), np.concatenate(zs)
    if d.size < 200:
        return None
    q10, q90 = np.quantile(d, [0.10, 0.90])
    fz = np.isfinite(z)
    out = dict(n=int(d.size), slope_all=_slope(d, D, np.ones_like(d, bool)),
               z_up=_slope(d, D, fz & (z > zcut)), z_down=_slope(d, D, fz & (z < -zcut)),
               n_z_up=int((fz & (z > zcut)).sum()), n_z_down=int((fz & (z < -zcut)).sum()),
               dec_up=_slope(d, D, d >= q90), dec_down=_slope(d, D, d <= q10),
               mid=_slope(d, D, (d > q10) & (d < q90)))
    return out


def event_study(es, h=4, zcut=4.0, quiet=2.5, pre=26, post=52, cover=0.8, min_vals=8, quiet_lag=1):
    Y = band_week_demean_levels(es)
    T, n = Y.shape
    d = Y[h:] - Y[:-h]
    absd = np.abs(d)
    sc = np.nanmedian(absd, axis=0) / ml.MAD_SD
    cnt = np.isfinite(d).sum(axis=0)
    z = d / sc
    z[:, ~((cnt >= 4 * min_vals) & np.isfinite(sc) & (sc > 1e-8))] = np.nan
    big = np.abs(z) > quiet
    paths = {"up": [], "down": []}
    ks = np.arange(-pre, post + 1)
    fin = np.isfinite(Y)
    for i in range(n):
        zi = z[:, i]
        cand = np.flatnonzero(np.abs(np.nan_to_num(zi)) > zcut)
        last = -10 ** 9
        for t in cand:
            if t - pre < 0 or t + post >= T or t < last + pre:
                continue
            if big[t - pre:t - quiet_lag + 1, i].any():
                continue
            if fin[t - pre:t + post + 1, i].mean() < cover:
                continue
            mv = Y[t + h, i] - Y[t, i]
            if not np.isfinite(mv) or abs(mv) < 1e-9:
                continue
            paths["up" if mv > 0 else "down"].append((Y[t + ks, i] - Y[t, i]) / mv)
            last = t
    out = {"ks": ks.tolist()}
    for k, P in paths.items():
        if len(P) < 10:
            out[k] = dict(n=len(P))
            continue
        P = np.array(P)
        out[k] = dict(n=int(P.shape[0]), median=np.nanmedian(P, axis=0).tolist(),
                      q25=np.nanpercentile(P, 25, axis=0).tolist(), q75=np.nanpercentile(P, 75, axis=0).tolist(),
                      mean_trim=[float(np.nanmean(np.clip(c[np.isfinite(c)], -3, 3))) if np.isfinite(c).any() else float("nan")
                                 for c in P.T],
                      frac_kept_half_52=float(np.nanmean(P[:, -1] >= 0.5)),
                      frac_kept_half_13=float(np.nanmean(P[:, pre + 13] >= 0.5)),
                      median_at=dict(zip([str(k) for k in (-13, 0, 4, 8, 13, 26, 39, 52, 65) if k <= post],
                                         [float(np.nanmedian(P[:, pre + k])) for k in (-13, 0, 4, 8, 13, 26, 39, 52, 65) if k <= post])))
    out["events_per_1000_entity_weeks"] = {k: 1000.0 * len(P) / max(float(fin.sum()), 1.0) for k, P in paths.items()}
    return out


def subset(es, mask):
    return dict(es, Xe=es["Xe"][:, mask], bands=es["bands"][mask], pr=es["pr"][mask],
                ids=None if es.get("ids") is None else es["ids"][:, mask])


def thirds(es, hP=(13, 52)):
    pr = es["pr"]
    q1, q2 = np.quantile(pr, [1 / 3, 2 / 3])
    groups = {"head_third": pr <= q1, "middle_third": (pr > q1) & (pr <= q2), "bottom_third": pr > q2}
    out = {}
    T = es["Xe"].shape[0]
    for g, m in groups.items():
        s = subset(es, m)
        o = {"n_entities": int(m.sum())}
        for h in hP:
            if h < T - 2:
                dm, df = ml.demeaned_increments(s, h)
                o[f"P0|{h}"] = ml.p0_stat(dm, df)
        dm13, _ = ml.demeaned_increments(s, 13)
        zt = own_z(dm13, 13)
        if zt:
            Z = np.concatenate([v for v in zt.values()])
            Z = Z[np.isfinite(Z)]
            o["S1|13"] = ml._ratio(Z) if Z.size >= 50 else float("nan")
        L = 52 if T > 80 else 13
        r = retention(s, 13, L)
        if r:
            o[f"ret|13|{L}"] = dict(up=r["z_up"], down=r["z_down"], n_up=r["n_z_up"], n_down=r["n_z_down"])
        out[g] = o
    return out


def absence_near_low(es, h=13, zcut=3.0, win=4):
    """D: absence within `win` weeks of the low point of big h-week moves (overlapping t; z against the
    entity's median |d|), falls (low at t+h) vs rises (low at t) vs all moves. E: calendar concentration of
    the low points: share of events in the 2% of weeks with the most events (falls vs rises)."""
    Y = band_week_demean_levels(es)
    T = Y.shape[0]
    d = Y[h:] - Y[:-h]
    sc = np.nanmedian(np.abs(d), axis=0) / ml.MAD_SD
    cnt = np.isfinite(d).sum(axis=0)
    z = d / sc
    z[:, ~((cnt >= 30) & np.isfinite(sc) & (sc > 1e-8))] = np.nan
    fin = np.isfinite(es["Xe"])
    nf = (~fin).astype(np.int32)
    C = np.vstack([np.zeros((1, nf.shape[1]), np.int32), np.cumsum(nf, axis=0)])
    out = {}
    for kind in ("down", "up", "all"):
        if kind == "down":
            tt, ii = np.nonzero(np.nan_to_num(z) < -zcut); low = tt + h
        elif kind == "up":
            tt, ii = np.nonzero(np.nan_to_num(z) > zcut); low = tt
        else:
            tt, ii = np.nonzero(np.isfinite(z)); low = tt + h
        if tt.size == 0:
            out[kind] = dict(n=0)
            continue
        lo = np.clip(low - win, 0, T); hi = np.clip(low + win + 1, 0, T)
        near = (C[hi, ii] - C[lo, ii]) > 0
        o = dict(n=int(tt.size), frac_absent_near_low=float(near.mean()))
        if kind != "all":
            cnts = np.bincount(low, minlength=T).astype(float)
            ntop = max(1, int(round(0.02 * T)))
            o["share_in_top2pct_weeks"] = float(np.sort(cnts)[::-1][:ntop].sum() / cnts.sum())
            o["max_week_share"] = float(cnts.max() / cnts.sum())
            o["top_weeks"] = [int(w) for w in np.argsort(-cnts)[:5]]
        out[kind] = o
    return out


def running_median(A, w=5, min_n=3):
    from numpy.lib.stride_tricks import sliding_window_view
    k = w // 2
    pad = np.full((k, A.shape[1]), np.nan)
    Ap = np.vstack([pad, A, pad])
    W = sliding_window_view(Ap, w, axis=0)
    cnt = np.isfinite(W).sum(axis=-1)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        m = np.nanmedian(W, axis=-1)
    m[cnt < min_n] = np.nan
    m[~np.isfinite(A)] = np.nan
    return m


def smoothed_p0(es, hs=(13, 26, 52)):
    """G: the pooled Var/IQR ratio (Fig. 1C statistic) on smoothed levels: 13-week trailing means (spikes,
    dips and most of the passing swing average out) and a centered 5-week running median (removes spikes and
    dips of 1-2 weeks, keeps steps)."""
    T = es["Xe"].shape[0]
    out = {}
    for nm, Z in (("raw", es["Xe"]), ("mean13", trailing_mean(es["Xe"])), ("median5", running_median(es["Xe"]))):
        e = dict(es, Xe=Z)
        for h in hs:
            if h < T - 15:
                dm, df = ml.demeaned_increments(e, h)
                out[f"{nm}|{h}"] = ml.p0_stat(dm, df)
    return out


def run(X, R, fl, K, ids=None, label=""):
    es = ml.entity_setup(X, R, fl, K, ids)
    T = es["Xe"].shape[0]
    es13 = dict(es, Xe=trailing_mean(es["Xe"]))
    o = {"T": T, "n_entities": int(es["Xe"].shape[1])}
    A = {}
    for nm, e in (("weekly", es), ("mean13", es13)):
        for h in (13, 52):
            for L in ((52,) if T > 80 else (13, 26)):
                r = retention(e, h, L, min_vals=(8 if h == 13 else 4))
                if r:
                    A[f"{nm}|h{h}|L{L}"] = r
    o["A_retention"] = A
    o["B_event_study"] = event_study(es)
    if T > 120:
        o["B13_event_study"] = event_study(es, h=13, zcut=3.0, quiet=2.5, pre=26, post=65, quiet_lag=13)
    o["C_thirds"] = thirds(es, hP=((13, 52) if T > 80 else (13, 26)))
    o["D_E_absence_calendar"] = absence_near_low(es)
    o["G_smoothed_p0"] = smoothed_p0(es, hs=((13, 26, 52) if T > 80 else (4, 13, 26)))
    return o


def main():
    panels = sys.argv[1:] or ["facebook_a", "instagram_hm", "reddit_comments_ext", "reddit_submissions_long"]
    out = {}
    for pn in panels:
        data, sb = ml.gold.load_cached(pn)
        o = run(data["X"], data["R"], data["floors"], int(data["K"]), data.get("ids"), pn)
        out[pn] = o
        A = o["A_retention"]
        print(f"== {pn} T={o['T']} n={o['n_entities']}", flush=True)
        for k, r in A.items():
            print(f"  A {k:22s} all {r['slope_all']:.3f} | z>3 up {r['z_up']:.3f} (n {r['n_z_up']}) down {r['z_down']:.3f} "
                  f"(n {r['n_z_down']}) | tenths up {r['dec_up']:.3f} down {r['dec_down']:.3f} mid {r['mid']:.3f}", flush=True)
        B = o["B_event_study"]
        for k in ("up", "down"):
            b = B[k]
            if "median_at" in b:
                print(f"  B {k:4s} n={b['n']} median path {b['median_at']} kept>=half@52 {b['frac_kept_half_52']:.2f}", flush=True)
        for g, c in o["C_thirds"].items():
            print(f"  C {g}: " + ", ".join(f"{k}={v if isinstance(v, (int, dict)) else round(v, 3)}" for k, v in c.items()), flush=True)
        print(f"  D/E {o['D_E_absence_calendar']}", flush=True)
    tag = "" if len(panels) == 4 else "_" + "_".join(panels)
    (HERE / f"shape_posthoc_data{tag}.json").write_text(json.dumps(out, indent=1, default=float))


if __name__ == "__main__":
    main()
