#!/usr/bin/env python3
"""POST HOC: shape_posthoc.run() on simulated panels, so that the shape of big moves in the data
(retention by sign on weekly levels and 13-week means, the event study of fresh 4-week moves, rank thirds,
absence near the low point) is read against the paper's model and the Goal 2 worlds.
Worlds: P4 (as fitted), Jstar and Hstar (pre-registered calibration values from results_<panel>.json),
W0 (jumps folded into smooth diffusion), P4v (post hoc one-trait world). Seeds 300.. (the eval seeds).

usage: python -u shape_worlds.py <panel> [--n 5]
"""
from __future__ import annotations

import argparse
import json
import time
import warnings
from pathlib import Path

import numpy as np

warnings.simplefilter("ignore")
import mech_lib as ml  # noqa: E402
import mech_posthoc as mp  # noqa: E402
import shape_posthoc as sp  # noqa: E402
from run_panel import _jsonable  # noqa: E402

gold = ml.gold
HERE = Path(__file__).resolve().parent


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("panel")
    ap.add_argument("--n", type=int, default=5)
    args = ap.parse_args()
    pn = args.panel
    cfg = gold.PANELS[pn]
    pre = json.loads((HERE / f"results_{pn}.json").read_text())
    t0 = time.time()

    def log(msg):
        print(f"[{pn} {time.time() - t0:7.1f}s] {msg}", flush=True)

    data, sb = gold.load_cached(pn)
    X, R, floors, K = data["X"], data["R"], data["floors"], int(data["K"])
    T = X.shape[0]
    sbp = sb if cfg["spec_b"] else None
    p4, a3 = ml.fit_p4_a3(X, R, K, floors, sbp)
    p4w, L0 = ml.world_ready(p4, X, cfg)
    a3w, L0a = ml.world_ready(a3, X, cfg)
    log("fit done")
    worlds = {
        "P4": ml.make_world("J", p4w, a3w, L0, L0a, lam=None),
        "Jstar": ml.make_world("J", p4w, a3w, L0, L0a, lam=pre["calibration"]["lam_star"]),
        "W0": ml.make_world("H", p4w, a3w, L0, L0a, s_L=0.0),
        "Hstar": ml.make_world("H", p4w, a3w, L0, L0a, s_L=pre["calibration"]["sL_star"]),
        "P4v": mp.make_posthoc_world("P4v", p4w, L0),
    }
    out = {"panel": pn, "label": "POST HOC (exploratory)", "n_seeds": args.n, "worlds": {}}
    for nm, w in worlds.items():
        w.T = T
        rows = []
        for s in range(args.n):
            Xs, Rs, fls, ids = w(300 + s)
            rows.append(sp.run(Xs, Rs, fls, K, ids))
            del Xs, Rs, fls, ids
        out["worlds"][nm] = rows
        A = [r["A_retention"].get("weekly|h13|L52" if T > 80 else "weekly|h13|L13", {}) for r in rows]
        B = [r["B_event_study"].get("up", {}).get("frac_kept_half_52", np.nan) for r in rows]
        log(f"  {nm}: weekly h13 z-up {np.nanmedian([a.get('z_up', np.nan) for a in A]):.3f} "
            f"z-down {np.nanmedian([a.get('z_down', np.nan) for a in A]):.3f}; event up kept>=half@52 {np.nanmedian(B):.2f}")
        (HERE / f"shape_worlds_{pn}.json").write_text(json.dumps(_jsonable(out), indent=1))
    out["elapsed_sec"] = round(time.time() - t0, 1)
    (HERE / f"shape_worlds_{pn}.json").write_text(json.dumps(_jsonable(out), indent=1))
    log("saved")


if __name__ == "__main__":
    main()
