# Final fresh-eyes review: 3-panel rival benchmark

I found no bug that changes a reported number. One latent code defect in the R3 floor reflection needs a one-line count before sign-off, and there are nine wording or table fixes, two of them material.

This was read-only: no data file opened, no simulation run, no repo file edited (`FINAL_REVIEW_FABLE_5_2.md` is still empty), and I did not read the other FINAL_REVIEW files. All checks were against the saved JSONs and the code.

## [BUG / MUST FIX]

**B1 (latent, no impact shown).** `rival_models_suite.py:588` and `:869` reflect with `floor + (floor - L_prop)`. An entity that starts below the floor by d is thrown to d above it on the first half-step.
- The rerun's `near-floor` check (`rerun_r3_goal2.py:100`) covers only the scored top-K, not the 3K buffer whose ranks compete with them.
- R3 and R1 rank scores at h=1 are close on Facebook and Comments, so a large effect is unlikely.
- Check: count all-N entities with `L_hat < floor` at each origin. Rerun R3 Goal 2 only if that count is not negligible.

## [WORDING / QUALIFICATION]

**W1 (material): R5 is confounded with its missing short-run noise layer.**
- R1 has the same lasting SD at rank K plus the layer and matches Facebook `dep` (0.0323 vs 0.0331). R5 gives 0.0033, and 57% of that is absences.
- The branching bound does not address this. The `k64-k4` inversion is not shown to survive a noise layer either: R1 gets +0.068 on Facebook with size-independent lasting variance plus the layer.
- Declination 3 in report §5 cites Suite A, which has no R5 arm.
- Either run "R5 + shared layer" (your call, it is a new run) or restrict R5 claims to block turnover and long-horizon calibration, stated as conditional on no transient layer.

**W2 (material): R3 beats P4 on Reddit Comments at h=52.** Six cells have the 90% upper bound below zero:

| Cell | Metric | Δ vs P4 | 90% UB |
|---|---|---:|---:|
| RC h52 `vol_high` | X CRPS | −5.6% | −4.3% |
| RC h52 `vol_high` | logR CRPS | −3.4% | −2.7% |
| RC h52 outer | X CRPS | −2.9% | −1.8% |
| RC h52 outer | logR CRPS | −0.9% | −0.0% |
| RC h52 all | X CRPS | −0.7% | −0.2% |
| RC h26 `vol_high` | X CRPS | −1.6% | −0.4% |

The report gives −0.7 and −2.9 but not `vol_high` or the bounds. "Winning Goal 2 across all three platforms" (§2) and Suite B's "nearly matching" need this.

**W3: R6 "over-predicts departures 5–6×" is measured against the wrong target.**
- The simulated `dep` (0.179 / 0.091 / 0.064) equals the all-top-K flux implied by the reported (τ, ν) (0.173 / 0.086 / 0.062), which is its calibration target.
- The 5–6× is against the established-cohort rate. Say R6 reproduces total flux but spreads it uniformly over ranks.
- `bnd` is ladder-mapped, so it should not sit among the native failures.
- F alone pins τ (Facebook 0.2535–0.262), so the verdict does not depend on the discovery-rate calibration.

**W4: the `M0_R6` `bnd` note gives the wrong cause.** The seeds are the same. P4 is bit-identical to Suite A on every Goal 1 statistic; M0 differs because `lam_exit > 0` sends it down the persistent-ID re-index path. On the Suite A path M0's Comments band [1.004, 1.019] contains 1.009, so M0 would be 10/24, not 9/24.

**W5: seven `R0_rw_raw` band cells do not match the JSON.** Medians match and the 1/24 count holds. Correct bands:

| Panel | Metric | Report | JSON |
|---|---|---|---|
| FB | `r1` | [0.16, 0.40] | [0.13, 0.48] |
| FB | `hd` | [0.97, 1.00] | [0.95, 1.00] |
| FB | `dep` | [0.030, 0.034] | [0.031, 0.035] |
| RC | `t10` | [0.53, 0.77] | [0.50, 0.74] |
| RC | `r1` | [0.13, 0.34] | [0.13, 0.28] |
| RS | `t10` | [0.43, 0.74] | [0.50, 0.67] |
| RS | `r1` | [0.08, 0.26] | [0.06, 0.26] |

**W6: the in-band count penalises narrow bands.**
- R5's head-share median is closer to the data than P4's on Facebook (0.245 vs 0.270, data 0.229) and Comments (0.597 vs 0.613, data 0.506), yet counts as a miss.
- R5's `r1 = 0.000` on Comments is the same median as P4, M0 and R3.
- Name the eight metrics (`bnd`, `t10`, `k64`, `k4`, `r1`, `hd`, `dep`, `imm`); I had to infer them, though they reproduce all nine counts.

**W7: R3's floor is inert in Goal 2.** It never reaches scored entities and the uniform drift cancels under top-K centring, so R3 vs R1 there is purely β = 0.20. "near-floor = 0.000" shows the floor is not engaged, not that it is tested.

**W8: provenance.**
- The calibrated parameters (`M_eff`, μ, τ, ν, `c_K`), "near-floor = 0.000" and the branching bound exist only in report prose. No log or script is saved.
- The reach probabilities are plausible: they sit inside (2/T)·exp(−2c/T) to 1/c on all three panels. "Exact" should be "Monte Carlo".
- The R2 pre-check figure is "loses to no-change by 15–40% on Reddit", not against P4.

**W9: small items.**
- On Facebook the Spec-B floor keeps its rank slope inside the "rank-homogeneous" layer.
- R2's "5 sc" excludes N empirical-Bayes homes.
- "Seven fair rivals" includes the declared strawman.
- Suite B's "audited by Fable 5.2" was pre-run only until this review.

## [CLEAN / SIGN-OFF]

- **P4 and M0 path:** Goal 2 `x_crps` and `cov90` are bit-identical to Suite A at every panel and horizon. P4 Goal 1 is identical on every statistic.
- **R3 fix:** `L_hat` is absolute and used once; floor, σ_L, shares and centring are consistent. The rerun reuses origins, cohorts and seeds. Merged JSONs equal their per-panel sources.
- **Units and centring:** every forecaster returns X relative to its own simulated top-K median, matching the truth target. h=1 is the first unseen week. All calibration uses the training prefix. Seeds are paired across arms.
- **Calibrators:** R5 `c_K / p_K` and mass conservation, R6 Eqs. 3–4, R2 finite-n variance of the mean, R3 σ refit sign and g = σ²/(2S_K).
- **Tables:** 263 of 270 Goal 1 cells; every Goal 2 aggregate and longest-horizon cell; all nine 24-cell counts; the 14 and 98 denominators; every Suite B row.
- **Signatures:** R0, R2, R6 (rank metrics), and R1/R4 with the bundled caveat.

## Outside the checklist

No `MODEL_STATUS`, `EXPOSURE_LEDGER` or `GATE_LEDGER` entry exists for this benchmark, the folder is untracked, and the panels are read from a scratch cache outside the repository.

A copy of this review is in the plan file at `/Users/hindman/.claude/plans/fresh-eyes-code-fluffy-pudding-of-4d798dee-8e9c-4d18-9bba-6219bb92e13f.md`.
