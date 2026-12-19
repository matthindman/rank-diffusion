# Independent Research Memo: Positioning the 9-Scalar Rank-Diffusion Model Against Prior Growth Models

**Task:** Answer the research question below independently, rigorously, and in clear prose. Do NOT touch any SEALED or EXPOSURE-UNKNOWN data (`llm_fitting/SEALED_PATHS.json`, `llm_fitting/EXPOSURE_LEDGER.md`). Read-only inspection of repository documents and literature reports is encouraged.

## The Question
> "Research previous work on growth models for similar systems, and especially the use of growth models on digital platforms. Explain in clear prose how our model with nine parameters (`P4_m3_9sc`) is different and how it departs from previous research findings in this area. What makes our model different and special? What happens if we use the basic models that others have tried to use on digital platforms or on similar systems on our data?"

## Repository Context to Read
1. **The 9-scalar model & 14-arm parsimony ablation:**
   - `llm_fitting/runs/2026-11-25_common_model/round10_council/PARSIMONY_ABLATION_REPORT.md`
   - `llm_fitting/runs/2026-11-25_common_model/round10_council/parsimony_fit_helper.py`
   - `llm_fitting/common_rankdiff.py` (top docstring, `CommonParams`, `CommonState.step_lasting`)
2. **Core substantive findings & Rounds 1–9 context:**
   - `llm_fitting/SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md`
   - `llm_fitting/SYNTHESIS_ROUNDS_1_TO_9_2026-11-27.md`
3. **Prior literature reviews & rival-model / null-world results on our data:**
   - `llm_fitting/runs/2026-10-19_literature_and_design_reviews/SYNTHESIS.md`
   - `llm_fitting/runs/2026-10-19_literature_and_design_reviews/REPORT_T1_opus-5.5.md` and `REPORT_T1_gpt-6-astra.md`
   - `llm_fitting/runs/2026-10-19_literature_and_design_reviews/REPORT_T2_opus-5.5.md` and `REPORT_T2_gpt-6-astra.md`
   - `paper/pnas_si.tex` (especially Section "Model atlas: every simulated model and how each fails" and Section "Heterogeneous growth")

## Standards for Your Response
1. **Be genuinely critical and fair to prior work:** Distinguish carefully between (a) what prior growth/rank models already achieved (Gibrat, Stanley/Amaral, Gabaix, Fernholz/Atlas, GLLM, Gomez, Baker & Smyth, Huberman & Adamic, Wu & Huberman, Ratkiewicz et al., Gleeson et al., Bentley/Acerbi, Blumm/Iñiguez, Hindman 2018, Ribeiro/Halfaker/TeBlunthuis, income-dynamics HIP/RIP & state-space ecology/finance models), (b) where our 9-scalar model genuinely departs from them or combines ingredients in a new way, and (c) where a skeptical referee would push back (e.g., honest limits of the 9-scalar model such as Reddit's asymmetric persistent decline, non-stationary secular shifts, fixed conventions like `λ_J = 0.02/wk`, or noting clearly which rival-model numbers came from the Oct 2026 null-world suite vs. the Nov 2026 9-scalar ablation suite).
2. **Ground every empirical claim in verified repository numbers** (never fabricate citations or statistics).
3. **Structure clearly in readable prose** (1,500–2,500 words max) covering:
   - Previous growth & rank models across similar systems and digital platforms;
   - How our 9-scalar model (`P4_m3_9sc`, plus what `C2_9sc_pure_param` adds) differs, departs from prior empirical findings, and what makes it special;
   - What happens empirically when classic/basic rival models are applied to our four DEVELOPMENT panels;
   - Any important caveats or referee pushbacks we must keep straight so we do not overclaim.
