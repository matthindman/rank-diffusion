#!/usr/bin/env python3
"""Point-accuracy check (fork C, 2026-12-17; development data): how much of the median-member MAE is
Monte Carlo noise of a 39-draw median?  Compares, at facebook_a origin 0 and reddit_submissions_long
origin 4, the GBM's noise-free median (members="quantile", middle member = loc + s * median(z)) with
its IID median-of-39 (from eval_gbm_dev_*.json), and P4's analytic Kalman mean with its median-of-39.

    OMP_NUM_THREADS=4 python -W ignore check_mc_noise.py
"""
import json
import sys
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import eval_gbm_dev as E  # noqa: E402

gold, gbm = E.gold, E.gbm
for pn, oi, tag in (("facebook_a", 0, "FB"), ("reddit_submissions_long", 4, "RS")):
    data, sb = gold.load_cached(pn)
    X, R, floors, K = data["X"], data["R"], data["floors"], int(data["K"])
    T = X.shape[0]
    hz = gold.PANELS[pn]["horizons"]
    mt = 78 if T >= 180 else (36 if T >= 80 else 22)
    origins = np.unique(np.round(np.linspace(mt, T - max(hz) - 1, 5)).astype(int)).tolist()
    T0 = origins[oi]
    med_K = np.array([np.nanmedian(X[t, np.isfinite(R[t]) & (R[t] <= K)]) for t in range(T)])
    Xr = X - med_K[:, None]
    X_tr, R_tr, fl_tr, pr_ord, coh = E.build_origin(X, R, floors, K, T0)
    allK = coh["all"]
    fq = gbm.forecast_gbm(X_tr, R_tr, fl_tr, K, hz, allK, n_ens=39, seed=9000 + 100 * oi, members="quantile")
    ev = json.load(open(HERE / f"eval_gbm_dev_{tag}.json"))["panels"][pn]["per_origin"]
    for h in hz:
        y = Xr[T0 - 1 + h, allK]
        ok = np.isfinite(y)
        mae_mid = np.mean(np.abs(fq[h][ok, 19] - y[ok]))
        g = ev["GBM"][oi][str(h)]["all"]
        p4 = ev["P4_m3_9sc"][oi][str(h)]["all"]
        print(f"{pn} o{oi} h={h}: GBM noise-free median MAE {mae_mid:.4f} | GBM median-of-39 MAE {g['mm_mae']:.4f} "
              f"(+{100 * (g['mm_mae'] / mae_mid - 1):.1f}%) | P4 Kalman mean MAE {p4['kal_mae']:.4f} | P4 median-of-39 MAE "
              f"{p4['mm_mae']:.4f} (+{100 * (p4['mm_mae'] / p4['kal_mae'] - 1):.1f}%) | GBM noise-free vs P4 Kalman "
              f"{100 * (mae_mid / p4['kal_mae'] - 1):+.1f}%")
