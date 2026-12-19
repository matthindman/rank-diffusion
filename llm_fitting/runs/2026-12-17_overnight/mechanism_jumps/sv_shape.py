#!/usr/bin/env python3
"""POST HOC: shape_posthoc.run() on the SV world (symmetric shocks, slowly varying lasting volatility, s_a from
bns_<panel>.json), 3 seeds, to see which of the shape findings a symmetric-shock world also produces.
Writes sv_shape_<panel>.json in the shape_worlds layout (worlds -> {"SV": [...]})."""
import json, sys, warnings
from pathlib import Path
import numpy as np
warnings.simplefilter("ignore")
import mech_lib as ml, shape_posthoc as sp, bns_posthoc as bp
from run_panel import _jsonable
HERE = Path(__file__).resolve().parent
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
        rows.append(sp.run(Xs, Rs, fls, K, ids))
    (HERE / f"sv_shape_{pn}.json").write_text(json.dumps(_jsonable({"panel": pn, "s_a": s_a, "worlds": {"SV": rows}}), indent=1))
    k = "weekly|h13|L52" if X.shape[0] > 80 else "weekly|h13|L13"
    for r in rows:
        A = r["A_retention"].get(k, {})
        B = r["B_event_study"]; B13 = r.get("B13_event_study", {})
        print(pn, f"s_a={s_a:.2f}", "ret up/down", round(A.get("z_up", np.nan), 3), round(A.get("z_down", np.nan), 3),
              "| ev4 up n", B["up"].get("n"), "at52", round(B["up"].get("median_at", {}).get("52", np.nan), 2),
              "down n", B["down"].get("n"), "at52", round(B["down"].get("median_at", {}).get("52", np.nan), 2),
              "| ev13 up at65", round((B13.get("up") or {}).get("median_at", {}).get("65", np.nan), 2),
              "down at65", round((B13.get("down") or {}).get("median_at", {}).get("65", np.nan), 2),
              "| G", {kk: round(v, 3) for kk, v in r["G_smoothed_p0"].items() if kk.endswith("|52")}, flush=True)
