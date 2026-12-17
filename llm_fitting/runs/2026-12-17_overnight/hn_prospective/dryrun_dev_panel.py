#!/usr/bin/env python3
"""Dry-run helper (development data only): write a lean development cache in hn_build_panel.py's
output format, so hn_runner.py can be checked against numbers already in the record before the
Hacker News run. Stories are faked (each domain-week's points split evenly over its item count)
and serve only to exercise the compound-Poisson code path.

  python3 dryrun_dev_panel.py PANEL_NAME OUT_DIR
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import hn_build_panel as hbp  # noqa: E402

CACHE = Path("/Users/hindman/.gemini/antigravity/brain/ce72fa6c-1e11-45f7-b5a4-535d19417227/scratch/panel_cache")


def main(pn: str, out: str):
    o = Path(out)
    o.mkdir(parents=True, exist_ok=True)
    d = np.load(CACHE / f"{pn}.npz", allow_pickle=True)
    X = d["X"].astype(np.float64)
    Cc = d["C"].astype(np.float64)
    K = int(d["K"])
    T, N = X.shape
    t_i, j_i = np.nonzero(np.isfinite(X))
    P = np.round(np.expm1(X[t_i, j_i])).astype(np.int64)
    C = np.maximum(np.round(Cc[t_i, j_i]), 1).astype(np.int64)
    week, dom = t_i.astype(np.int64), j_i.astype(np.int64)
    M = np.zeros_like(P)
    np.savez_compressed(o / "hn_weekly_long.npz", week=week, dom=dom, P=P, C=C, M=M, n_dom=N, T=T)
    cs = np.minimum(C, 50)
    s_week = np.repeat(week, cs)
    s_dom = np.repeat(dom, cs)
    s_pts = np.repeat(P // cs, cs)
    np.savez_compressed(o / "hn_story_points.npz", week=s_week, dom=s_dom, points=s_pts)
    U = hbp.build_universe(week, dom, P, C, M, N, T, K, T)
    np.savez_compressed(o / "hn_panel_full.npz", X=U["X"].astype(np.float32), R=U["R"].astype(np.float32),
                        C=U["C"].astype(np.float32), M=U["M"].astype(np.float32), floors=U["floors"],
                        rperm=U["rperm"], pres=U["pres"], member_dom=U["member_dom"], dates=d["dates"], K=K)
    R0 = d["R"].astype(np.float64)
    same_members = bool(U["X"].shape[1] == N)
    # rank agreement with the cache (identical universe => ranks should agree up to ties)
    Rn = U["R"][:, np.argsort(U["member_dom"])] if same_members else None
    agree = float(np.mean((Rn == R0) | (np.isnan(Rn) & np.isnan(R0)))) if same_members else None
    print(json.dumps(dict(panel=pn, T=T, N=N, K=K, B=int(U["X"].shape[1]), same_members=same_members,
                          rank_agreement=agree)), flush=True)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
