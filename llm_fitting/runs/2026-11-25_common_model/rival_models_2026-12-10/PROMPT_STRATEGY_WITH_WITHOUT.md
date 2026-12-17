# Strategic Methodological Question for PNAS Paper: Running Rival Models "Without" vs. "With" Our Shared 2-Timescale Layer

**Context (read ONLY `RIVAL_MODELS_3PANEL_REPORT.md` if needed; no simulations, no file edits, no sealed data):**
In our 3-panel rival-model benchmark (`llm_fitting/runs/2026-11-25_common_model/rival_models_2026-12-10/RIVAL_MODELS_3PANEL_REPORT.md`), we evaluated our 9-scalar model (`P4_m3_9sc`) and 12-scalar parent (`M0_R6`) against 7 competing models across Facebook Pages, Reddit Comments, and Reddit Submissions:
- **No gifted 2-timescale layer:** `R0_rw_raw` (1-state textbook Gibrat RW calibrated to 1-week changes), `R2_ar1_fixedhome` (stationary AR(1)+obs+absence), `R5_neutral_wf` (mass-conserving Wright–Fisher neutral copying calibrated to rank-$K$ lasting variance + absence), and `R6_iniguez_flux` (Iñiguez et al. 2022 Eqs. 3–4 rank flux + absence).
- **Gifted our shared 2-timescale layer** (our rank-homogeneous Gaussian AR(1) passing wave + 1-week observation noise + absence + calendar-aligned Kalman filter, plus observed starting ladder and—for `R4`—our 6-step drift refinement): `R1_gibrat_core` (6 sc), `R3_firm_gabaix` ($\beta = 0.20$, 6 sc), and `R4_atlas_smooth` (6 sc).

**The Owner's Question:**
Noticing that we gifted `R1`, `R3`, and `R4` a substantial chunk of our own paper's machinery (which shrinks their Goal 2 CRPS gap vs. `P4_m3_9sc` to `+2.9%`–`+4.2%` and gives them overlapping Goal 1 in-band counts `7–10/24`), the owner initially suggested running the rivals **both without and with** our shared layer—and then paused to ask the prior substantive question:
> *"Actually, I'm not sure if running them both ways is a good idea or whether we should run them both ways. What is the right substantive approach here for a PNAS paper?"*

## Please Answer Concisely (Max ~400 Words, High-Signal, Direct Judgment)
1. **Should we run competing models both WITHOUT and WITH our shared 2-timescale noise/absence/Kalman layer, or not?** Why or why not from a PNAS editorial and referee perspective?
2. **Specifically evaluate each potential addition (keep / SI-only / skip):**
   - `R3_firm_gabaix_native` (1-state firm-like Gabaix without our 2-timescale layer)
   - `R4_atlas_smooth_native` (1-state smooth Brownian Atlas without our 2-timescale layer)
   - `R5_neutral_wf + shared transient layer` (gifting our AR(1)+obs+Kalman layer to Wright–Fisher neutral copying)
   - A 1-state continuous diffusion calibrated to **long-run lasting $\sigma_L$** (no transient layer) as the opposite horn to `R0_rw_raw` (1-week $\sigma$)
3. **What is the cleanest, most convincing way to frame and structure the rival-model section of the PNAS paper** so that (a) we never beat up strawmen, (b) we don't hide our own paper's core two-timescale contribution by silently gifting it away, and (c) we avoid benchmark sprawl?
