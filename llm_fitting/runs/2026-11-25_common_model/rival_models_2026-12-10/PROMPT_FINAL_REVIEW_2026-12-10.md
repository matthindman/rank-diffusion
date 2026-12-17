# Fresh-Eyes Code & Results Audit: 3-Panel Rival-Model Benchmark

**Task:** Conduct an independent, read-only, fresh-eyes review of the final code and results for our 3-panel rival-model benchmark (**Facebook Pages**, **Reddit Comments**, **Reddit Submissions**; Instagram excluded by design). Do **not** open sealed data, do **not** run simulations, and do **not** edit any files.

**Files to inspect:**
1. `llm_fitting/runs/2026-11-25_common_model/rival_models_2026-12-10/rival_models_suite.py` (all 9 arms: `M0_R6`, `P4_m3_9sc`, and rivals `R0`–`R6`)
2. `llm_fitting/runs/2026-11-25_common_model/rival_models_2026-12-10/rerun_r3_goal2.py` (surgical Goal 2 rerun for `R3_firm_gabaix` after a `last_pmean` bug fix)
3. The helper functions called by `rival_models_suite.py` in `llm_fitting/common_rankdiff.py` and `llm_fitting/runs/2026-11-25_common_model/round3_gold_benchmark.py` (specifically check calling conventions, return units, centering, and variance/scale definitions!)
4. `llm_fitting/runs/2026-11-25_common_model/rival_models_2026-12-10/RIVAL_MODELS_3PANEL_REPORT.md` (final report)
5. `llm_fitting/runs/2026-11-25_common_model/rival_models_2026-12-10/rival_g1_results.json` and `rival_g2_results.json` (final JSONs — spot-check headline numbers, `R3` post-fix numbers, and 90% bands)
6. `llm_fitting/SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md` (Suite B lines 253–285 — verify numbers and claims match the report and JSONs)

## Specific Audit Checklist (Concise, High-Signal, No Scope Bloat)
1. **Code Correctness & Interface Integrity:** Check every rival calibrator, Goal 1 simulator, and Goal 2 forecaster (`R0`–`R6`), plus `P4_m3_9sc` and `M0_R6` in `rival_models_suite.py` and `rerun_r3_goal2.py`. Are there **any remaining bugs, unit/centering mismatches, double-counted offsets, sign errors, RNG/seeding errors, or unfair calibration shortcuts**?
2. **Number & Table Verification:** Do the tables and prose in `RIVAL_MODELS_3PANEL_REPORT.md` and Suite B of `SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md` accurately match `rival_g1_results.json` and `rival_g2_results.json` (including the post-fix `R3_firm_gabaix` numbers, Goal 1 bands, and separate 14-cell vs. 98-cell Goal 2 denominators)?
3. **Fairness & Substantive Conclusions:** Are the reported failure signatures genuinely characteristic of each model family on our data, and are the caveats/qualifications (including `P4`'s own Goal 1 misses, `R1`/`R4` bundled comparison, `R5` overflow-entrant branching bound, and `R6` native rank vs. ladder-mapped metrics) accurate and PNAS-ready?
4. **Clear Bottom-Line Verdict:** Classify any finding strictly as:
   - **[BUG / MUST FIX]** (actual code bug or numerical discrepancy requiring fix/rerun)
   - **[WORDING / QUALIFICATION]** (small prose or table fix, no rerun needed)
   - **[CLEAN / SIGN-OFF]** (verified and PNAS-ready as reported)
