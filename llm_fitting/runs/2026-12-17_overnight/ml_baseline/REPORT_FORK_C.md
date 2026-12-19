# Fork C: a flexible ML forecast baseline on the development panels

Fork C (Claude Opus 5.5 subagent) ran this work, 2026-12-17, 20:35–21:35 JST. The harness refuses report files from a subagent, so the main session filed this report verbatim at 21:40 from the fork's final message. Development data only: no Hacker News, sealed or held-out data was touched. Nothing outside `ml_baseline/` was edited.

**Evidence tier.** Exploratory development measurement. It is not a gate: there are 5 overlapping origins per panel, on the panels that selected the model, which if anything favours the model.

## 1. The forecaster (frozen; `API_READY.md`)

- **File and version.** `gbm_forecaster.py`, version `gbm_ls_v1`, sha256 `9600410379c7f7a1514b6056005cb715e17243a6f536e5f3800b9e80dd3eb471`, frozen at 20:55 JST. It is the version the Hacker News protocol pinned (amendment A3).
- **Model.** A sklearn HistGradientBoosting location model with a scale model.
- **Output.** IID ensemble members of X(T0−1+h) − med_K(T0−1+h), conditional on presence.
- **Speed.** 64–130 s per origin at 4 threads. Output is deterministic across thread counts.
- **Changes from the brief**, all made before any comparison arm was scored and documented in the docstring:
  1. **IID members, not j/40 quantiles.** Fair CRPS scores quantile members 2.3% too low.
  2. **Tree cap raised from 300 to 1000.** The 300 cap was binding: the chosen size was 279–300 at 8 of 9 test horizons. Disclosure: at one FB origin the fork had already seen the 300-cap version score 0.1–0.2% better. It kept 1000, as decided beforehand on validation evidence.
  3. **The permanent-rank feature is an expanding mean,** so no training row carries a later week.

## 2. Design

`eval_gbm_dev.py` uses Suite A's exact Goal 2 design (§2z-ec):
- 4 panels × 5 origins;
- the same cohorts and 7 strata;
- fair CRPS and exact cov90.

M0_R6 and P4 were re-fitted with `fit_all_arms`, restricted to those two arms, and forecast with Suite A's seeds. They reproduce Suite A's stored X-CRPS to 4 decimals in all 17 cells. The context baseline NC_EMP is no change plus empirical h-week changes drawn from the entity's rank band. Bounds are one-sided 90%, t(0.90, 4) across origins.

## 3. All-cohort X-CRPS (negative % = GBM better)

| cell | P4 | M0_R6 | GBM | NC_EMP | GBM vs P4 % [LB, UB] | GBM vs M0 % | origins GBM better | cov90 P4/GBM |
|---|---|---|---|---|---|---|---|---|
| FB h1 | .2979 | .2980 | .2917 | .3404 | −2.1 [−3.0, −1.2] | −2.1 | 5/5 | .882/.898 |
| FB h4 | .3409 | .3411 | .3366 | .4016 | −1.3 [−1.9, −0.6] | −1.3 | 4/5 | .891/.906 |
| FB h13 | .4267 | .4273 | .4250 | .5012 | −0.4 [−1.0, +0.1] | −0.6 | 3/5 | .892/.902 |
| FB h26 | .5081 | .5100 | .5149 | .5731 | **+1.4 [+0.4, +2.3]** | +1.0 | 1/5 | .890/.896 |
| IG h1 | .4634 | .4658 | .4530 | .5819 | −2.3 [−2.5, −2.0] | −2.7 | 5/5 | .890/.901 |
| IG h4 | .5048 | .5076 | .4955 | .6266 | −1.8 [−2.0, −1.6] | −2.4 | 5/5 | .887/.896 |
| IG h13 | .5793 | .5842 | .5820 | .7053 | +0.5 [−0.6, +1.5] | −0.4 | 3/5 | .886/.888 |
| RC h1 | .2080 | .2074 | .2040 | .2466 | −1.9 [−2.3, −1.6] | −1.7 | 5/5 | .903/.897 |
| RC h4 | .2535 | .2526 | .2479 | .2963 | −2.2 [−2.8, −1.6] | −1.9 | 5/5 | .908/.892 |
| RC h13 | .3229 | .3213 | .3126 | .3623 | −3.2 [−4.1, −2.4] | −2.7 | 5/5 | .920/.898 |
| RC h26 | .3952 | .3927 | .3835 | .4288 | −3.0 [−4.6, −1.4] | −2.4 | 4/5 | .917/.883 |
| RC h52 | .5031 | .5009 | .4824 | .5183 | −4.1 [−5.6, −2.6] | −3.7 | 5/5 | .904/.879 |
| RS h1 | .1235 | .1236 | .1197 | .1404 | −3.2 [−4.0, −2.4] | −3.3 | 5/5 | .921/.899 |
| RS h4 | .1580 | .1578 | .1525 | .1750 | −3.6 [−4.9, −2.4] | −3.5 | 5/5 | .927/.893 |
| RS h13 | .2179 | .2176 | .2078 | .2335 | −4.7 [−6.0, −3.4] | −4.6 | 5/5 | .938/.905 |
| RS h26 | .2826 | .2826 | .2680 | .2940 | −5.3 [−7.3, −3.4] | −5.3 | 5/5 | .940/.899 |
| RS h52 | .3800 | .3806 | .3576 | .3851 | −5.9 [−6.5, −5.3] | −6.0 | 5/5 | .940/.896 |

- **Overall.** The GBM beats P4 in 15 of 17 cells: mean −2.55%, median −2.25%. Its upper bound is below 0 in 14 cells. The GBM is significantly worse only at FB h26. Against M0_R6 the mean is −2.56%.
- **By horizon.** h ≤ 4: −2.3% (8 cells). h = 13: −2.0% (4 cells). h ≥ 26: −3.4% (5 cells).
- **NC_EMP** trails P4 by 13.6% on average.
- **Head (≤ K/16).** P4 is as good as the GBM or better on FB at h = 4, 13 and 26 (+1.1, +3.8, +6.4%) and on RC at h = 4 (+2.0%). RC at h = 26 and 52 (+3.5, +9.7%) has wide bounds. The GBM's relative advantage at h = 13 is smaller in the head than in the outer band on all 4 panels. These head rows use one ensemble seed per origin, so under the 20-seed rule they are not claims.
- **Outer band.** The GBM's largest gains are in Reddit's outer band: −4.4% to −6.9% at h ≥ 13.
- **Short training windows.** The GBM loses when the training window is short relative to the horizon. At IG h13 it is worse by +2.7% at T0 = 22 and +1.4% at T0 = 26. At FB h26 it is worse by +3.6% at T0 = 36 and by +0.7% at T0 = 59.

## 4. Why the GBM wins (development diagnostics)

- **The model's volatility heterogeneity is too weak.** This is the sharpest finding.
  - P4's 90% coverage falls from the calm to the volatile tercile in 17 of 17 cells. The mean drop is 0.039, with the lower bound above 0 in every cell. The GBM's drop is 0.007.
  - P4's ratio of interval widths, volatile over calm, is smaller than the GBM's in every cell. Example, RS h52: 1.19 against 1.50.
  - On RS, P4 covers 0.95–0.96 for calm entities, so its intervals are too wide there.
- **Entities revert after large moves more than the model expects.** P4's analytic-point residual has a negative slope on the past 13-week change at h = 4–13 on all four panels, with bounds excluding 0:

  | panel | h = 4 | h = 13 |
  |---|---|---|
  | FB | −0.027 | −0.054 |
  | IG | −0.029 | −0.041 |
  | RC | −0.057 | −0.038 |
  | RS | −0.086 | −0.152 |

  At h = 52 the RC slope turns positive (+0.094).
- **Point gains are modest.**
  - Median of 39 members: the GBM's MAE is 1–2% lower at h ≤ 4 and 3–5% lower at long Reddit horizons.
  - Against P4's noise-free analytic mean the GBM is 0–3% better or worse.
  - The 39-draw median alone adds 1–3% MAE (`check_mc_noise.log`).
- **What drives the GBM** (grouped permutation importance):
  - At short horizons, location comes from recent-change features: permuting them raises MAE by 30–38%.
  - At h ≥ 26, level and rank dominate (+14–26%).
  - The scale model is worth 1.2–5.8% of CRPS.
- **Harness asymmetry ruled out.** Dropping the draws in which P4's own absence mask hides the entity changes its X-CRPS by −0.13% to +0.32%.

## 5. Reading

- The 9-scalar moment-fitted model is not the best forecaster of individual movement on development data. A learner with about 10^4 leaf values per horizon, trained on the loss, beats it by a typical 2–3%, at most 6%. That gap is as large as the model's own margins over the augmented rivals.
- The model comes within 0–6% of that learner and is as good or better at the head at medium and long horizons on FB and RC. It does better with short histories. It also generates ranks, shares, turnover and the rank-size structure, none of which the GBM forecasts.
- Not settled here:
  - Development data is where the model was selected.
  - 5 overlapping origins do not make a gate.
  - The GBM's hyperparameters were fixed, not tuned.
  - The universe was chosen with lookahead; this applies to every arm.

## 6. Note added by the main session

The fork's final message ended with five suggested predictions for the Hacker News protocol. They were written after the registered Hacker News pass had finished, though the fork did not see its outputs. They were never registered, so they are not scored as predictions.

The registered Hacker News outcome for this forecaster is in `../hn_prospective/HN_RESULTS_REPORT.md`, G1. There the GBM's development advantage did not appear: −0.8% overall, +0.6% at h = 1, −4.2% at h = 52.

## 7. Files (all in `ml_baseline/`)

| file | contents |
|---|---|
| `gbm_forecaster.py`, `API_READY.md` | the forecaster |
| `smoke_test_gbm.py`, `smoke_*.log` | smoke test |
| `eval_gbm_dev.py`, `eval_gbm_dev_{FB,IG,RC,RS}.{json,log}`, `eval_gbm_dev_test_fb_o0.json`, `eval_test_fb_o0.log` | evaluation |
| `summarize_gbm_dev.py` → `tables_gbm_dev.md` | six tables |
| `diagnose_gbm_importance.py`, `gbm_importance_o-1.{json,log}` | permutation importance |
| `diagnose_presence_conditioning.py`, `presence_conditioning.{json,log}` | absence conditioning and momentum |
| `check_mc_noise.{py,log}` | Monte Carlo noise of the 39-draw median |

Heavy runs went through `heavy_lock`, with `RANKDIFF_HEAVY_SLOTS=4`, `OMP_NUM_THREADS=4` and `caffeinate`. Swap stayed at 287.5 MB.
