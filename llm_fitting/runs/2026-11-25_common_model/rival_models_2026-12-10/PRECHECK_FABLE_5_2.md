# Pre-run review: do not launch yet

Three problems need fixing first: Goal 2 crashes at the first rival, R5 is degenerate on all three panels, and R5/R6 get artifact values on part of the Goal 1 card. Each fix is small. R1, R3, R4, the R6 core and the Goal 2 scorer are sound.

I read the suite and the scoring and model code, smoke-tested every simulator and forecaster on a synthetic panel, and printed calibration moments on the three DEVELOPMENT caches. Nothing was written to disk and no gate evaluation was run.

## Fix before the run

**1. Goal 2 crashes in three of the five custom forecasters.** Results are saved only when a panel finishes and R0 is the third arm, so the run dies on the first origin.
- **R0 and R2** (`rival_models_suite.py:716`, `:760`): `cr._top_k_center` already returns shape `(T, 1)`, so `med_tr[:, None]` builds a `(T, T, N)` array and both fail with IndexError. Take `[:, 0]` once at the top of each function.
- **R3** (`rival_models_suite.py:820`, `:830`): it reads `filt["med_T0"]`, `P00` and `P01`, which `cr.filter_endpoints` does not return. The filter returns `last_pmean`, `P11` = Var(L), `P12` = Cov(L, ξ) and `P22` = Var(ξ). Renaming only the missing keys would silently use Var(L) where Var(ξ) is meant.
- With in-memory stand-ins for these fixes, all nine arms forecast and score on the synthetic panel.

**2. R5 (neutral copying) has fewer tokens than entities.** The pooled one-week share variance (`rival_models_suite.py:306`) is mostly short-run noise, so the fitted M_eff lands at or near the hard-coded 5,000 floor.

| Panel | Fitted M_eff | K | Top-K extinct at week 0 | One token vs rank-K level (log) | M from lasting variance at K |
|---|---|---|---|---|---|
| Facebook | 5,000 (floor) | 3,500 | 53% | 11.9 vs 10.2 | 2.2e6 |
| Reddit Comments | 5,000 (floor) | 12,500 | 88% | 11.1 vs 5.9 | 1.8e8 |
| Reddit Submissions | 7,431 | 5,000 | 67% | 10.9 vs 8.0 | 2.2e7 |

- **Consequence:** K-level statistics come out NaN, and Goal 2 scores extinct entities at X = 0, several log units off. A referee will read that as a strawman.
- **Fix:** calibrate on the lasting variance at rank K, as Opus's precheck recommended: `c_K = 1/σ_L²`, `M = c_K / p_K`, using the constant lasting SD already computed for R1/R4. The head then moves 0.02–0.6% a week, which is the textbook neutral failure.
- **Clip:** remove the `[5,000, 5e7]` clip; the ceiling would bind on Reddit Comments after the fix.
- **Evidence to report:** the one-week implied M_eff by rank band (850–31,000, below K nearly everywhere) shows the short-run calibration cannot sustain the list.
- **μ:** use `mu_slide`. `mu_disc` is 35 times larger on Facebook and measures boundary crossings, not innovation.

**3. R5 and R6 get slot-artifact values in Goal 1.** `structure_stats_id_aware` (`rival_models_suite.py:59`) overrides turnover, head share, ladder and boundary ratio by persistent ID. It leaves `dep_rate`, the departure split, the gapped asymmetry statistics and `r2`/`r3` computed on columns that are rank slots for these two arms.
- **Synthetic check:** `dep_rate` is 0.39 (R5) and 0.91 (R6) against 0.02–0.03 for every other arm, and gapped ρ is NaN. `dep` is printed in the Goal 1 table and saved.
- **Fix:** re-index each R5/R6 simulation to one column per persistent ID and score it through `gold.structure_stats` like every other arm, or blank those fields.

## Fix or disclose

**4. R6's fitted world over-discovers in the actual window.** The solver matches Eqs. 3–4 exactly, but Eq. 4 is a long-run rate, and the first sweep of the 3K buffer dominates an 86–213 week window.

| Panel | τ | ν | Flux F: data / sim | Discovery rate: data / sim |
|---|---|---|---|---|
| Facebook | 0.254 | 0.0059 | 0.173 / 0.176 | 0.022 / 0.051 |
| Reddit Comments | 0.119 | 0.0018 | 0.086 / 0.087 | 0.007 / 0.020 |
| Reddit Submissions | 0.084 | 0.0013 | 0.062 / 0.063 | 0.005 / 0.018 |

τ is pinned by F, so R6's headline failure (uniform jumps at 8–25% a week destroy head stability) does not depend on this. Either take N as the distinct IDs ever in the list, as the paper does, or save the simulated moments beside the fit and say so.

**5. R4 does not get the drift refinement that P4 and M0 get** (`rival_models_suite.py:507`, `:1161`). The parsimony report records that dropping the refinement alone moves the Reddit Comments departure rate from 0.0149 to 0.0091 (`PARSIMONY_ABLATION_REPORT.md`, A6). Add R4 to the refinement tuple, or compare it with `C1_9sc_analytic`.

**6. R2 Goal 2 is slightly handicapped by its posterior.** Neither item changes its verdict: even with unshrunk homes it loses to no-change by 15–40% at h = 52 on Reddit.
- Home and deviation are drawn independently, which widens h = 1–4 intervals; by my estimate the CRPS cost is 1–2%.
- The 0.05 variance floor binds in most bands, so homes get only 0.18–0.39 weight on the entity's own mean. Measured cost at the longest horizon is at most 2.5% in point-forecast MAE.

## Checked and sound

- **R2 fit and start:** ρ̂ is 0.90–0.98, interior to the grid; the Goal 1 starting ladder is barely inflated (Facebook head share 0.268 vs 0.253).
- **R3:** drift, units, reflection and the σ refit are right. The floor sits 5–10 log units below rank K and never binds, so label R3 as the firm size–variance law, not a test of Gabaix's floor.
- **R6:** the substep realization reproduces F, and absence double-counting is negligible (absence is at most 0.5% inside the top K).
- **Goal 2 scorer:** it matches the existing one; cohorts are prefix-defined and every arm is centred on its own simulated top-K median. I found no leakage beyond the retrospective roster and Spec-B curve Astra flagged.
- **R1 vs R4:** they score identically to three decimals in Goal 2 on the synthetic panel; only Goal 1 separates them.

The current self-test exercises none of the forecasters. Adding a synthetic call to each one, and running `--g2 facebook_a` alone first, would have caught item 1.

## Not yet done

- **Review file:** the full review is in `~/.claude/plans/independent-methods-graceful-canyon-of-700ae26e-2171-4a1a-a401-664a06562ea8.md`. `PRECHECK_FABLE_5_2.md` is still empty because plan mode blocks writes outside the plan file.
- **Record:** my read-only contact with the three DEVELOPMENT caches is not yet in `EXPOSURE_LEDGER.md` or `MODEL_STATUS.md`, for the same reason.
- **Plan approval:** the plan-approval tool is not available in this session, so I could not submit the plan formally.
