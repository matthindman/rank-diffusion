# Independent Project Status & PNAS Foundation Review (2026-12-17)

You are acting as a senior, fair-minded, constructive **PNAS-caliber external reviewer** auditing the current status of the `rank-diffusion` project before the author begins drafting full manuscript prose.

## Strict Safety & Scope Rules
- **Read-only audit of DEVELOPMENT files only.** NEVER touch or inspect any path listed in `llm_fitting/SEALED_PATHS.json` (no Reddit 2023–24, YouTube, Wikipedia, or external drives).
- **Focus on big-picture scientific soundness, NOT nitpicking or scope creep.** Do NOT recommend large new experimental rounds, codebase rewrites, or minor cosmetic tweaks unless a **core PNAS claim** literally fails without them.

## Core Documents & Figures to Inspect
Read these primary files carefully (and spot-check `llm_fitting/MODEL_STATUS.md` or underlying development JSONs whenever verifying a key claim):
1. `llm_fitting/PROGRAM_STATE.md`
2. `llm_fitting/SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md` *(primary focus: foundation for the PNAS paper)*
3. `paper/pnas_template_9sc.tex` and `paper/keynumbers_9sc.tex`
4. `llm_fitting/runs/2026-11-25_common_model/round10_council/PARSIMONY_ABLATION_REPORT.md`
5. `llm_fitting/runs/2026-11-25_common_model/rival_models_2026-12-10/RIVAL_MODELS_3PANEL_REPORT.md`
6. The 4 standardized PNAS Dream Hybrid figures (inspect visually if your tools allow):
   - `llm_fitting/figures_substantive_2026-11-27/fig1_paradox_overtaking_tails.png`
   - `llm_fitting/figures_substantive_2026-11-27/fig2_scale_volatility_model.png`
   - `llm_fitting/figures_substantive_2026-11-27/fig3_twotimescale_rivals_ablation.png`
   - `llm_fitting/figures_substantive_2026-11-27/fig4_departures_and_concentration.png`

## Required Review Structure (Crisp, Substantive, ~900–1,400 words)

### 1. Overall Readiness as a PNAS Paper Foundation
- Does `SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md` (paired with `paper/pnas_template_9sc.tex` and Figs. 1–4) provide a compelling, publishable intellectual foundation for a PNAS research article?
- What is the paper's strongest genuine contribution, and what are the 1–2 sharpest objections a skeptical PNAS editor or referee will raise?

### 2. Audit of the Five Core Stylized Facts
For each of Findings 1–5 in `SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md`, give an explicit verdict — **[AGREE]**, **[AGREE WITH REFINEMENT]**, or **[DISPUTE]** — and state concisely whether the stylized fact, intuition, and caveats are scientifically robust.

### 3. Scrutiny of the Central Methodological Claim ("No Off-the-Shelf and No Smaller Model")
Evaluate our claim that **no off-the-shelf classic literature model and no smaller (<9-scalar) model** produces a unified framework handling both **macro-level structure** and **micro-level calibrated movement of individual endpoints**:
- Does the combined evidence (Suite A 4-panel ablation + Suite B 3-panel Display 1/Display 2 rival benchmark + companion arms) genuinely earn this claim?
- Are all boundary conditions and concessions stated honestly and prominently enough (e.g., `R1/R3/R4` augmented comparators, `R3` firm-like $\beta=0.20$ beating `P4` in Comments outer/high-vol at `h=52`, `P4`'s Instagram `r1 = 0.775` trade-off, `P4`/`C2` pending direct `Gate v1` and canonical `MODEL_STATUS` logging, `ladder_obs` as input, fixed conventions like $\lambda_J = 0.02/\text{wk}$, conditional dev origins, and untouched held-out platforms)?
- Is there any hidden vulnerability in how Suite A (4 panels, November) and Suite B (3 panels, December) are juxtaposed?

### 4. Accuracy of the 9-Scalar vs. 12-Scalar Model Description
Check whether the stylized facts and technical descriptions of the **12-scalar parent (`Common-S2` / `M0_R6`)**, the **9-scalar core (`P4_m3_9sc`)**, and the **pure analytical twin (`C2_9sc_pure_param`)** are accurate, transparent about what is estimated vs. fixed vs. empirically refined, and mutually consistent across `SUBSTANTIVE_INSIGHTS`, `pnas_template_9sc.tex`, `keynumbers_9sc.tex`, and Figs. 1–4.

### 5. Prioritized Action List (Strictly Separated to Prevent Scope Creep)
- **`[MUST FIX / HIGH-VALUE SUBSTANTIVE]`** (at most 3–5 items, or "None"): Only changes that meaningfully strengthen the scientific validity, consistency, or referee-proofing of the paper's core claims.
- **`[LEAVE ALONE / DO NOT SCOPE-CREEP]`**: Things that are tempting to polish or expand, but should explicitly NOT be pursued before drafting / held-out testing.
