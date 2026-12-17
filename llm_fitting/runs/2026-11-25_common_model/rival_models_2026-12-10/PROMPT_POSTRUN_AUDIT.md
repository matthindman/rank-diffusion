# Post-Run Independent Audit: Methods, Implementation & 3-Panel Rival Results

**Task:** Independently audit our completed 3-panel rival-model benchmark (Facebook Pages, Reddit Comments, Reddit Submissions; Instagram excluded). Read ONLY the files below (no sealed data, no new simulations).

**Files to inspect:**
1. `llm_fitting/runs/2026-11-25_common_model/rival_models_2026-12-10/rival_models_suite.py` (exact implemented code, including all pre-run fixes from Opus, Astra, and Fable)
2. `llm_fitting/runs/2026-11-25_common_model/rival_models_2026-12-10/RIVAL_MODELS_3PANEL_REPORT.md` (full 3-panel Goal 1 + Goal 2 tables and failure-mode synthesis)
3. `llm_fitting/runs/2026-11-25_common_model/rival_models_2026-12-10/rival_g1_results.json` and `rival_g2_results.json` (if you want to spot-check any specific number, stratum, or `[q05, q95]` band)

## Specific Audit Questions (Keep Concise, High-Signal, Zero Scope Bloat)
1. **Fairness & Implementation Verdict:** For each of the 7 rival models (`R0_rw_raw`, `R1_gibrat_core`, `R2_ar1_fixedhome`, `R3_firm_gabaix`, `R4_atlas_smooth`, `R5_neutral_wf`, `R6_iniguez_flux`), do you agree that it is **properly implemented and fairly calibrated** on Facebook Pages, Reddit Comments, and Reddit Submissions—and that the observed failure modes are genuinely characteristic of that model family on our data rather than an implementation artifact?
2. **Any Remaining Artifact, Misstatement, or Overclaim?** Flag ONLY genuinely substantive issues (e.g., a bug in `R1`–`R6`, a misleading table label, an overclaimed failure mode, or an important caveat a PNAS referee would raise about how a rival was evaluated—such as `R6`'s conditional ladder mapping vs. native rank metrics, `R3`'s non-binding floor, `R1`/`R4`'s shared layer vs. `P4`'s extra 3 scalars, or `P4`'s own imperfections like Submissions `t10 = 0.133` vs `0.300`).
3. **Final Sign-Off:** State clearly which rival conclusions are **PNAS-ready as reported** and whether any single claim or arm needs qualification or re-running.
