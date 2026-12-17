# Independent Methods & Code Fairness Review (Fable 5.2)

**Task:** Independently review our multi-platform rival-model benchmark design AND its exact implementation BEFORE we execute the full 3-panel compute (Facebook Pages, Reddit Comments, Reddit Submissions; Instagram excluded). We specifically want to catch anything significant that other reviewers may have missed so we do NOT have to redo the run.

**Read-only files to inspect:**
1. `llm_fitting/runs/2026-11-25_common_model/rival_models_2026-12-10/RIVAL_SPEC_PROPOSAL.md` (background & design goals)
2. `llm_fitting/runs/2026-11-25_common_model/rival_models_2026-12-10/rival_models_suite.py` (exact implemented calibrators, Goal 1 simulators, Goal 2 forecasters, and ID-aware scorer for `R0`–`R6`, `P4_m3_9sc`, `M0_R6`)
3. `llm_fitting/runs/2026-11-25_common_model/round3_gold_benchmark.py` and `llm_fitting/common_rankdiff.py` (only as needed to verify compatibility)

Do NOT touch any SEALED or EXPOSURE-UNKNOWN data (`llm_fitting/SEALED_PATHS.json`).

## Focus of Your Audit (Concise, High-Signal, Zero Scope Bloat)
1. **Fairness & Fidelity of Every Rival (`R0`–`R6`):** Read the exact code in `rival_models_suite.py`. Is every competing simpler model (`R0_rw_raw`, `R1_gibrat_core`, `R2_ar1_fixedhome`, `R3_firm_gabaix`, `R4_atlas_smooth`, `R5_neutral_wf`, `R6_iniguez_flux`) faithfully and fairly calibrated to each platform so its observed failures will genuinely reflect that model family rather than a coding bug, wrong scaling, or strawman handicap?
2. **Subtle Code or Math Bugs:** Check specifically:
   - `R2_ar1_fixedhome` (variogram NNLS fit, EB shrinkage, 1-state Kalman filter, Goal 1 starting dispersion);
   - `R3_firm_gabaix` (reflected floor, local drift $\bar{g}$, 2-state Kalman init, centering/units);
   - `R5_neutral_wf` ($M_{\text{eff}}$ and $\mu$ closed-form calibration, volume scaling back to `X`, handling of extinct original IDs in Goal 2 `X_cond` and `R`);
   - `R6_iniguez_flux` (exact Eqs. 3–4 solver, 4-substep Poisson realization, Goal 1 ID-aware turnover/boundary ratio, Goal 2 handling of replaced original IDs);
   - `structure_stats_id_aware` and `eval_origin_universal` (any subtle leakage, centering mismatch, or asymmetric treatment between rivals and `P4_m3_9sc` / `M0_R6`!).
3. **Anything Significant Missed?** Flag only genuinely substantive issues that would invalidate a *PNAS* referee comparison—do NOT propose unnecessary codebase expansion.
