# Focused Research Council (1 Round): Is There a Simpler, Pared-Down Version of Round 6 Worth Testing?

You are an independent member of our two-model Research Council advising the *PNAS*-track `rank-diffusion` program. You are working **independently** (do not read any other files inside `parsimony_council_2026-11-27/`).

## Ground Rules (Strict)
1. **Read-only & strictly DEVELOPMENT data:** Do NOT edit files, do NOT open any SEALED or EXPOSURE-UNKNOWN datasets (`llm_fitting/SEALED_PATHS.json`).
2. **Context to read:**
   - `llm_fitting/SYNTHESIS_ROUNDS_1_TO_9_2026-11-27.md` (§2 exact equations & Round 6 fitted parameter atlas, §4 scorecards, §6 Dead-End Registry)
   - `llm_fitting/runs/2026-11-25_common_model/round10_council/ROUND10A_REPORT.md` (showing Screens S1–S5 cleanly validated Round 6 `fdaf0be` and triggered freezing development extensions)
   - `llm_fitting/SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md` (the 5 vetted stylized facts)
   - Optionally inspect `llm_fitting/common_rankdiff.py` to check how rank slopes, Spec-B, absence, exit, jumps, and balancing drift actually interact in code.

## The Owner's Question
> *"Is it likely that there is a reduced, pared-down, simpler version of our model (`Common-S2`, 12 free scalars) that would be worth testing? Something that would capture most of the performance but with a simpler, lower-parameter form?"*

For reference, the 12 free scalars in Round 6 `Common-S2` (`scale_moment="meta"`, `asymmetry=False`) are:
- **Core lasting (3):** `σ_L0`, `β` (size slope), `c_J` (rare-jump variance split; `λ_J=0.02` fixed, rank scaling currently inherited from `b_ξ`)
- **Core passing & noise (6):** `φ`, `a_ξ`, `b_ξ` (passing rank slope), `a_obs`, `b_obs` (weekly noise rank slope), `s_vol` (entity volatility spread)
- **Observation hygiene (3):** `a_abs`, `b_abs` (weekly temporary absence logit), `λ_exit` (bottom-buffer permanent exit hazard)

One tentative ablation ladder has been proposed:
1. `R6` (12 sc: full champion)
2. `Size-blind` (11 sc: `β = 0`)
3. `Shared noise slope` (10 sc: `β = 0, b_ξ = b_obs`)
4. `Rank-homogeneous dynamical core` (9 sc: `β = b_ξ = b_obs = 0`, i.e., 6 dynamical + 3 hygiene)
5. `Minimal clean-panel core` (6 sc: `β = b_ξ = b_obs = 0`, no absence/exit)

## Your Task (Concise, Concrete Council Memo — ~1,000–1,600 words)

Answer in four tight sections:

### 1. Candid Judgment: Is a Pared-Down Model Likely to Work—and Which Reductions Are Best?
- Critically evaluate the tentative 5-rung ladder above. Don't rubber-stamp it!
- **What other reductions** might be *better* or cleaner (e.g., dropping `λ_exit`? Dropping `b_abs`? Dropping `s_vol` in Goal 1 vs Goal 2? Fixing `φ` or `s_vol`? Removing non-free empirical machinery like `innov_pool` vs. Gaussian innovations or `deconvolve_starting_ladder`? Separating *dynamical* vs. *hygiene* parameters)?
- **What hidden mathematical or code traps** lurk in zeroing `β`, `b_ξ`, `b_obs`, or `a_abs/b_abs/λ_exit`? (Check specifically: Facebook's Spec-B floor interaction with `b_obs = 0`; jump rank scaling when `b_ξ = 0`; head calibration / top-10 turnover / Submissions' steep `b_ξ = 0.17, b_obs = 0.22`; Instagram's `13.8%` exits; and what happens to `Gate v1` vs. `Goal 2 CRPS/cov90` at the head vs. body!)

### 2. Recommended Exact Ablation Design (What to Run Right Now)
- Give the **exact list of 4–6 nested reduced models** we should actually run on the 4 DEVELOPMENT panels (name, exact mathematical restriction, exact scalar count, and how each interacts with Spec-B and drift refinement).
- Specify the **exact evaluation metrics** we must inspect so a pared-down model cannot look artificially good by hiding head-calibration or Instagram-exit damage (remember Screen S1 showed `Gate v1` alone has `SE = 0.010–0.020`, whereas `Goal 2` CRPS/cov90 by rank stratum and `Goal 1` boundaries/turnover/departures are much sharper!).

### 3. Decision Rule: Replace Round 6 Primary, Keep as Companion Core, or Publish as an Ablation Table?
- Given our *PNAS* goals (clarity, hypothesis testing—including testing `β = 0` on YouTube/Wikipedia—and avoiding development overfitting), give a crisp decision rule:
  - What exact empirical result would justify **promoting a pared-down model** over Round 6 `12 sc` as the primary held-out arm?
  - Versus keeping Round 6 `12 sc` as primary and using the reduced model as a **stated pared-down comparator / ablation table**?

### 4. One-Paragraph Prediction Before Running
State your honest pre-run prediction: which exact pared-down variant (if any) will tie Round 6 within noise, and where specifically you expect the `6-scalar` or `9-scalar` rank-homogeneous core to crack.
