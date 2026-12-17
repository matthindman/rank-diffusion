#!/usr/bin/env python3
"""Intake for the prospective Hacker News test (PROTOCOL_HN_PROSPECTIVE_2026-12-17.md §1).

Reads the blind download, applies the registered entity rule, aggregates to domain-weeks, runs
the fail-closed intake gate (I1-I4) and the K rule, and writes:

  OUT/hn_weekly_long.npz     long table of every domain-week: week, dom, P (points), C (stories),
                             M (comments)
  OUT/hn_story_points.npz    story-level week, dom, points (for the compound-Poisson null)
  OUT/hn_domains.json        id -> hostname (never printed by this script)
  OUT/hn_panel_full.npz      full-panel universe arrays in the development-cache layout:
                             X, R, C, M (T x B float32), floors (T), rperm, pres, member_dom, dates, K
  OUT/intake_report.json     counts and pass/fail only

Prints counts only: no hostname, no activity value. With --synthetic N it writes a synthetic
download (for the dry run) to OUT/synthetic_raw/ first and builds from that.

The universe helpers (`perm_rank_window`, `build_universe`) are imported by hn_runner.py, so the
full-panel and origin-safe universes are built by one code path.
"""
from __future__ import annotations

import argparse
import glob
import gzip
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit

import numpy as np

START = int(datetime(2018, 12, 3, tzinfo=timezone.utc).timestamp())
T_WEEKS = 212
WEEK = 7 * 86400
CAL_WEEKS = 78
MIN_STORIES_WEEK = 2000


# --------------------------------------------------------------------------- entity rule
def hostname_of(url) -> str | None:
    if not url or not isinstance(url, str):
        return None
    try:
        h = urlsplit(url.strip()).hostname
    except ValueError:
        return None
    if not h:
        return None
    h = h.lower().rstrip(".")
    if h.startswith("www."):
        h = h[4:]
    if not h or h == "news.ycombinator.com":
        return None
    return h


# --------------------------------------------------------------------------- read download
def read_download(raw_dir: str) -> tuple[dict, list]:
    files = sorted(glob.glob(os.path.join(raw_dir, "hn_stories_*.jsonl.gz")))
    oid, cat, url, pts, ncm = [], [], [], [], []
    i1_fail = 0
    n_windows = 0
    for fp in files:
        with gzip.open(fp, "rt", encoding="utf-8") as f:
            for line in f:
                w = json.loads(line)
                n_windows += 1
                if w["nbHits"] > 1000 or w["n"] != w["nbHits"]:
                    i1_fail += 1
                for h in w["hits"]:
                    oid.append(str(h.get("objectID")))
                    cat.append(int(h.get("created_at_i") or -1))
                    url.append(h.get("url"))
                    p = h.get("points")
                    pts.append(int(p) if p is not None else 0)
                    c = h.get("num_comments")
                    ncm.append(int(c) if c is not None else 0)
    markers = sorted(glob.glob(os.path.join(raw_dir, "hn_stories_*.jsonl.gz.done.json")))
    fails = []
    for mp in markers:
        fails += json.load(open(mp)).get("failures", [])
    return dict(oid=oid, cat=np.array(cat, dtype=np.int64), url=url, pts=np.array(pts, dtype=np.int64),
                ncm=np.array(ncm, dtype=np.int64), files=len(files), windows=n_windows,
                i1_fail=i1_fail + len(fails)), fails


# --------------------------------------------------------------------------- universe
def weekly_ranks_all(week: np.ndarray, dom: np.ndarray, X: np.ndarray, T: int) -> tuple[np.ndarray, np.ndarray]:
    """Rank of each domain-week row among the domains present that week (X descending, domain-id
    tiebreak, as minimal_rankdiff._rank_within), and N_t (domains present per week)."""
    order = np.lexsort((dom, -X, week))
    rank = np.empty(week.size, dtype=np.int64)
    wk_sorted = week[order]
    starts = np.searchsorted(wk_sorted, np.arange(T), side="left")
    ends = np.searchsorted(wk_sorted, np.arange(T), side="right")
    for t in range(T):
        a, b = starts[t], ends[t]
        rank[order[a:b]] = np.arange(1, b - a + 1)
    n_t = (ends - starts).astype(np.int64)
    return rank, n_t


def perm_rank_window(week, dom, X, n_dom: int, T: int, w0: int, w1: int):
    """Absence-penalized permanent rank over weeks [w0, w1) for every domain id (absent weeks at
    floor N_t + 1). Returns (perm, presence_fraction); domains never present get +inf."""
    sel = (week >= w0) & (week < w1)
    wk, dm, xx = week[sel], dom[sel], X[sel]
    rank, n_t = weekly_ranks_all(wk, dm, xx, T)
    floors = n_t[w0:w1] + 1.0
    W = w1 - w0
    sum_rank = np.bincount(dm, weights=rank.astype(float), minlength=n_dom)
    sum_floor_present = np.bincount(dm, weights=(n_t[wk] + 1.0), minlength=n_dom)
    n_pres = np.bincount(dm, minlength=n_dom).astype(float)
    perm = (sum_rank + (floors.sum() - sum_floor_present)) / W
    perm[n_pres == 0] = np.inf
    return perm, n_pres / W


def k_rule(perm: np.ndarray, pres: np.ndarray) -> tuple[int, bool]:
    order = np.argsort(perm, kind="stable")
    for K in range(2048, 255, -64):
        band = order[K // 2:K]
        if band.size == K - K // 2 and np.all(np.isfinite(perm[band])) and pres[band].mean() >= 0.75:
            return K, False
    return 256, True


def build_universe(week, dom, P, C, M, n_dom: int, T: int, K: int, w1: int):
    """Members = top 4K by absence-penalized permanent rank over weeks [0, w1); dense T x B arrays for
    all T weeks; ranks within the universe in every week; floors = present members + 1."""
    X_all = np.log1p(P.astype(float))
    perm, pres = perm_rank_window(week, dom, X_all, n_dom, T, 0, w1)
    B = 4 * K
    order = np.argsort(perm, kind="stable")[:B]
    order = order[np.isfinite(perm[order])]
    col = np.full(n_dom, -1, dtype=np.int64)
    col[order] = np.arange(order.size)
    keep = col[dom] >= 0
    wk, cc = week[keep], col[dom[keep]]
    Bm = order.size
    X = np.full((T, Bm), np.nan)
    Cm = np.zeros((T, Bm))
    Mm = np.zeros((T, Bm))
    X[wk, cc] = X_all[keep]
    Cm[wk, cc] = C[keep]
    Mm[wk, cc] = M[keep]
    R = np.full((T, Bm), np.nan)
    floors = np.empty(T)
    ids = np.arange(Bm)
    for t in range(T):
        ok = np.flatnonzero(np.isfinite(X[t]))
        o = ok[np.lexsort((ids[ok], -X[t, ok]))]
        R[t, o] = np.arange(1, o.size + 1)
        floors[t] = o.size + 1.0
    pen = np.where(np.isfinite(R), R, floors[:, None])
    rperm_in = pen[:w1].mean(axis=0)
    pres_in = np.isfinite(R[:w1]).mean(axis=0)
    return dict(X=X, R=R, C=Cm, M=Mm, floors=floors, rperm=rperm_in, pres=pres_in, member_dom=order, K=K)


# --------------------------------------------------------------------------- synthetic download
def write_synthetic(out_raw: str, n_dom: int = 3000, seed: int = 0):
    """A synthetic download in the same file format: domains with lognormal base rates, a slow
    random walk in level, occasional jumps and heavy-tailed story points. For the dry run only."""
    rng = np.random.default_rng(seed)
    os.makedirs(out_raw, exist_ok=True)
    base = rng.normal(-1.0, 1.4, n_dom)
    lvl = base.copy()
    hosts = [f"site{i:05d}.example" for i in range(n_dom)]
    recs = []
    oid = 0
    for t in range(T_WEEKS):
        lvl += rng.normal(0, 0.05, n_dom) + (rng.random(n_dom) < 0.01) * rng.normal(0, 0.8, n_dom)
        lam = np.exp(lvl) * 1.5
        n = rng.poisson(lam)
        for i in np.flatnonzero(n):
            for _ in range(n[i]):
                ts = START + t * WEEK + int(rng.integers(0, WEEK))
                pts = int(1 + rng.pareto(1.1) * 3 * np.exp(0.3 * base[i]))
                recs.append(dict(objectID=str(oid), url=f"https://www.{hosts[i]}/a{oid}", points=pts,
                                 num_comments=int(rng.poisson(pts / 3)), created_at_i=ts))
                oid += 1
        # filler stories without URL and from tiny domains so the weekly-count gate is met
        for _ in range(2100):
            ts = START + t * WEEK + int(rng.integers(0, WEEK))
            recs.append(dict(objectID=str(oid), url=f"http://tiny{rng.integers(0, 10**6)}.example/x", points=1,
                             num_comments=0, created_at_i=ts))
            oid += 1
    recs.sort(key=lambda r: r["created_at_i"])
    path = os.path.join(out_raw, "hn_stories_synthetic.jsonl.gz")
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for a in range(0, len(recs), 900):
            ch = recs[a:a + 900]
            f.write(json.dumps(dict(lo=ch[0]["created_at_i"], hi=ch[-1]["created_at_i"] + 1, nbHits=len(ch),
                                    n=len(ch), hits=ch)) + "\n")
    with open(path + ".done.json", "w") as f:
        json.dump(dict(month="synthetic", failures=[]), f)


# --------------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("raw_dir")
    ap.add_argument("out_dir")
    ap.add_argument("--synthetic", type=int, default=0, help="write and use a synthetic download with N domains")
    a = ap.parse_args()
    t0 = time.time()
    os.makedirs(a.out_dir, exist_ok=True)
    raw_dir = a.raw_dir
    if a.synthetic:
        raw_dir = os.path.join(a.out_dir, "synthetic_raw")
        write_synthetic(raw_dir, n_dom=a.synthetic)

    d, fails = read_download(raw_dir)
    n_raw = len(d["oid"])
    # dedup by objectID (I3: same id, different creation time)
    first = {}
    i3_conflicts = 0
    keep_idx = []
    for j, o in enumerate(d["oid"]):
        if o in first:
            if d["cat"][first[o]] != d["cat"][j]:
                i3_conflicts += 1
            continue
        first[o] = j
        keep_idx.append(j)
    keep_idx = np.array(keep_idx, dtype=np.int64)
    cat = d["cat"][keep_idx]
    week_all = (cat - START) // WEEK
    in_win = (week_all >= 0) & (week_all < T_WEEKS)
    hosts = [hostname_of(d["url"][j]) for j in keep_idx]
    has_host = np.array([h is not None for h in hosts]) & in_win
    stories_week = np.bincount(week_all[has_host], minlength=T_WEEKS)
    i2_fail_weeks = int(np.sum(stories_week < MIN_STORIES_WEEK))

    uniq = sorted({h for h, ok in zip(hosts, has_host) if ok})
    hid = {h: i for i, h in enumerate(uniq)}
    sel = np.flatnonzero(has_host)
    s_week = week_all[sel].astype(np.int64)
    s_dom = np.array([hid[hosts[j]] for j in sel], dtype=np.int64)
    s_pts = np.maximum(d["pts"][keep_idx][sel], 0)
    s_ncm = np.maximum(d["ncm"][keep_idx][sel], 0)

    # domain-week aggregation
    n_dom = len(uniq)
    key = s_week * n_dom + s_dom
    uk, inv = np.unique(key, return_inverse=True)
    P = np.bincount(inv, weights=s_pts).astype(np.int64)
    C = np.bincount(inv).astype(np.int64)
    M = np.bincount(inv, weights=s_ncm).astype(np.int64)
    week = (uk // n_dom).astype(np.int64)
    dom = (uk % n_dom).astype(np.int64)

    np.savez_compressed(os.path.join(a.out_dir, "hn_weekly_long.npz"), week=week, dom=dom, P=P, C=C, M=M,
                        n_dom=n_dom, T=T_WEEKS)
    np.savez_compressed(os.path.join(a.out_dir, "hn_story_points.npz"), week=s_week, dom=s_dom, points=s_pts)
    with open(os.path.join(a.out_dir, "hn_domains.json"), "w") as f:
        json.dump(uniq, f)

    # K rule on the calibration window (weeks 0..77), all domains
    X_all = np.log1p(P.astype(float))
    perm_cal, pres_cal = perm_rank_window(week, dom, X_all, n_dom, T_WEEKS, 0, CAL_WEEKS)
    K, clamped = k_rule(perm_cal, pres_cal)

    # full-panel universe (development convention)
    U = build_universe(week, dom, P, C, M, n_dom, T_WEEKS, K, T_WEEKS)
    B = 4 * K
    present_per_week = np.isfinite(U["X"]).sum(axis=1)
    i4 = bool(U["X"].shape[1] == B and np.all(present_per_week >= K))
    dates = np.array([(datetime(2018, 12, 3) + timedelta(weeks=t)).strftime("%Y-%m-%d") for t in range(T_WEEKS)])
    np.savez_compressed(os.path.join(a.out_dir, "hn_panel_full.npz"),
                        X=U["X"].astype(np.float32), R=U["R"].astype(np.float32), C=U["C"].astype(np.float32),
                        M=U["M"].astype(np.float32), floors=U["floors"], rperm=U["rperm"], pres=U["pres"],
                        member_dom=U["member_dom"], dates=dates, K=K)

    rep = dict(
        raw_records=n_raw, files=d["files"], windows=d["windows"], unique_stories=int(keep_idx.size),
        stories_in_window=int(in_win.sum()), stories_with_host=int(has_host.sum()), domains=n_dom,
        domain_weeks=int(uk.size),
        I1_windows_failing=int(d["i1_fail"]), I1_pass=bool(d["i1_fail"] == 0),
        I2_weeks_below_min=i2_fail_weeks, I2_pass=bool(i2_fail_weeks == 0),
        stories_per_week_min=int(stories_week.min()), stories_per_week_max=int(stories_week.max()),
        I3_conflicts=int(i3_conflicts), I3_pass=bool(i3_conflicts == 0),
        K=int(K), B=int(B), K_rule_clamped_S1=bool(clamped),
        universe_members=int(U["X"].shape[1]), min_present_members_per_week=int(present_per_week.min()),
        I4_pass=i4, intake_pass=bool(d["i1_fail"] == 0 and i2_fail_weeks == 0 and i3_conflicts == 0 and i4),
        synthetic=bool(a.synthetic), elapsed_s=round(time.time() - t0, 1),
    )
    with open(os.path.join(a.out_dir, "intake_report.json"), "w") as f:
        json.dump(rep, f, indent=2)
    print(json.dumps(rep, indent=2), flush=True)
    if not rep["intake_pass"]:
        sys.exit(3)


if __name__ == "__main__":
    main()
