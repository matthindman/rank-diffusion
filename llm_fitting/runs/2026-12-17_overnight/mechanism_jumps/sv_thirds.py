#!/usr/bin/env python3
"""POST HOC: is the rise/fall retention asymmetry a generic product of big moves meeting the rank-dependent
drift? Retention by permanent-rank third in the SV world (symmetric shocks, slowly varying volatility, s_a from
bns_<panel>.json), 3 seeds, against the data's thirds (shape_posthoc_data.json)."""
import json, sys, warnings
from pathlib import Path
import numpy as np
warnings.simplefilter("ignore")
import mech_lib as ml, shape_posthoc as sp, bns_posthoc as bp
HERE = Path(__file__).resolve().parent
out = {}
for pn in sys.argv[1:]:
    cfg = ml.gold.PANELS[pn]
    data, sb = ml.gold.load_cached(pn)
    X, R, fl, K = data["X"], data["R"], data["floors"], int(data["K"])
    p4, a3 = ml.fit_p4_a3(X, R, K, fl, sb if cfg["spec_b"] else None)
    p4w, L0 = ml.world_ready(p4, X, cfg)
    s_a = json.loads((HERE / f"bns_{pn}.json").read_text())["sv_calibration"]["s_a_star"]
    w = bp.make_sv_world(p4w, L0, s_a)
    w.T = X.shape[0]
    rows = []
    for s in range(3):
        Xs, Rs, fls, ids = w(300 + s)
        es = ml.entity_setup(Xs, Rs, fls, K, ids)
        rows.append(sp.thirds(es, hP=(13, 52)))
    out[pn] = dict(s_a=s_a, thirds=rows)
    for th in ("head_third", "middle_third", "bottom_third"):
        rk = [k for k in rows[0][th] if k.startswith("ret|")][0]
        up = [r[th][rk]["up"] for r in rows]; dn = [r[th][rk]["down"] for r in rows]
        print(pn, th, "SV rises", np.round(up, 3), "falls", np.round(dn, 3), flush=True)
(HERE / "sv_thirds.json").write_text(json.dumps(out, indent=1, default=float))
