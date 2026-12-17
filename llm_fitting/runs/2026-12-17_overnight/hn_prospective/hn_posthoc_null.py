#!/usr/bin/env python3
"""POST HOC (after the registered pass): the count-noise null for H2/H2b.

Scope note S2 fired (outer-band median weekly points 8 < 10), and the protocol says H2–H3
are then "reported beside their count-noise null". The registered runner computed that null
for H3 only. This script applies the same 20 compound-Poisson worlds (the runner's own
`compound_poisson_world`, seeds 700–719) to H2's and H2b's statistics through the runner's
own code path (dvs.band_setup + dvs.inc_stats, 13-week block means with >= 7 present weeks).
It is labelled post hoc everywhere it is reported; it does not re-score H2 or H2b.
"""
import json
import sys
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import hn_runner as hr  # noqa: E402  (imports the frozen module stack; main() is not run)

PANEL = HERE.parents[3] / "data/raw/hn_derived_2018-12_2022-12"
full, lng, sto = hr.load_panel(PANEL)
K = int(full["K"])
fl = full["floors"]
H = [1, 2, 4, 8, 13, 26, 52]


def tails(Xw):
    Xc, band_of, nb, pr_ord, pres = hr.dvs.band_setup(Xw, full["R"].astype(float), fl, K)
    st = hr.dvs.inc_stats(Xc, band_of, nb, H)
    T = Xw.shape[0]
    nbk = T // 13
    Xb = np.full((nbk, Xw.shape[1]), np.nan)
    with np.errstate(all="ignore"):
        for b in range(nbk):
            blk = Xc[13 * b:13 * b + 13]
            cnt = np.isfinite(blk).sum(axis=0)
            Xb[b] = np.where(cnt >= 7, np.nanmean(blk, axis=0), np.nan)
    stb = hr.dvs.inc_stats(Xb, band_of, nb, [1, 2, 3, 4])
    return ({h: st.get(f"pool|{h}", {}).get("ratio_iqr") for h in H},
            {13 * l: stb.get(f"pool|{l}", {}).get("ratio_iqr") for l in [1, 2, 3, 4]},
            {h: st.get(f"pool|{h}", {}).get("var") for h in H})


emp_t, emp_b, emp_v = tails(full["X"].astype(float))
nul_t, nul_b, nul_v = [], [], []
for s in range(20):
    Xn = hr.compound_poisson_world(full, sto, K, 700 + s)
    a, b, v = tails(Xn)
    nul_t.append(a)
    nul_b.append(b)
    nul_v.append(v)


def q(lst, k, p):
    vals = [d[k] for d in lst if d.get(k) is not None]
    return float(np.percentile(vals, p)) if vals else None


out = dict(
    note="POST HOC; count-noise null for H2/H2b (S2 fired). Same worlds as the registered H3 null.",
    data_tail=emp_t, data_block13=emp_b, data_var=emp_v,
    null_tail={h: dict(q05=q(nul_t, h, 5), med=q(nul_t, h, 50), q95=q(nul_t, h, 95)) for h in H},
    null_block13={k: dict(q05=q(nul_b, k, 5), med=q(nul_b, k, 50), q95=q(nul_b, k, 95)) for k in (13, 26, 39, 52)},
    null_var={h: dict(med=q(nul_v, h, 50)) for h in H},
)
(HERE / "out" / "hn_posthoc_null.json").write_text(json.dumps(out, indent=1, default=float))
print(json.dumps(out, indent=1, default=float))
