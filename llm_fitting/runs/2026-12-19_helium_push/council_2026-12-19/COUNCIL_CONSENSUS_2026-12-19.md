# Research Council Consensus Synthesis (2026-12-19): Reviewing the Helium Push

**Panel:** **Astra 6.3** (OpenAI, `codex exec -m gpt-6.3-astra`), **Fable 5.2** (Anthropic, `claude -p --model fable`), **Gemini Neon** (Google, `Gemini Neon (High)`)  
**Protocol:** 2-stage anonymized Delphi cross-examination (Stage 1 blind independent code + JSON audits → Stage 2 anonymized Peer X/Y/Z cross-examination and probability update).  
**Target Reviewed:** `llm_fitting/runs/2026-12-19_helium_push/` (commit `6ab4ef2` on GitHub `main`).  
**Owner's Threshold:** Continue if `P(refined model ≥ 9-scalar P4_m3_9sc on macro structure, calibrated individual forecasts, and parsimony) > 10%`.

---

## 1. Unanimous Consensus Verdict & Probability Convergence

> **Decision: `PURSUE` Thread A (`γ_L` coupling) ONLY — mean `P(≥ P4_m3_9sc) = 38%` (range `32–45%`), `3.2×–4.5×` above the owner's `10%` threshold.** Park Thread B (SV model) and hold Thread C (external platforms) pending narrow cleanup.

| Council Member | Stage 1 `P` | **Stage 2 `P(≥ P4_m3_9sc)`** | Thread A (`γ_L`) | Thread B (SV model) | Thread B (SV empirical) | Thread C (model / paper) |
|---|---:|---:|---:|---:|---:|---|
| **Astra 6.3** | `40%` | **`32%`** | `30%` | `6%` | `65%` | `0%` model / `50%` SO N-only |
| **Fable 5.2** | `40%` | **`37%`** | `35%` | `5%` | `65%` | `0%` model / `55%` SO, `15%` GH |
| **Gemini Neon** | `62%` | **`45%`** | `45%` | `7%` | `65%` | `0%` model / `35%` SO box |
| **Consensus** | `47%` | **`38%` (`32–45%`)** | **`37%`** | **`6%`** | **`65%`** | **`0%` model (SO hedged; GH held)** |

**Why every member moved toward `32–45%`:**
- **Downward pressure (real defects caught by the council):**
  1. **Forecast-conditioned Goal 2 cohort (`exp7:254–258`):** `coh &= np.all(np.isfinite(fc[mn][h][0]), axis=1)` intersects survival across 39 draws × 6 models (repeating `MODEL_STATUS §2z-dy`).
  2. **Cache lookahead (`build_t9_cache.py:110–123`) & Gate v1 universe slicing (`exp7:321–382`):** full-period `4K` selection precedes prefix estimation; Gate v1 lacked 2,000-draw bootstrap CI coverage and per-split paired errors.
  3. **Flat 51-cell absolute calibration (`|cov90 − 0.90|`):** `2.496 → 2.479 → 2.572 pp` — signed tilt improvements (`+4.03 → +2.58 → +1.45 pp`) conceal deteriorating `cov90` in `17/17` cells (`FB h=26` calm `91.2% → 87.7% → 84.7%`).
  4. **Un-refit plug-in arms & Jensen variance leak (`common_rankdiff.py:890, 1419`):** `γ_L=0.5` silently shrinks diffusive lasting variance by `~6–10%` because `E[v]=1 ≠ E[v^{0.5}]`; `σ_L0`, `c_J`, and `drift_g` were never refit.
  5. **Historical `fit_gamma_L` record (`MODEL_STATUS §2z-dx` / line `14354`)** worsened CRPS — though Astra noted `fit_gamma_L` mechanically returns `0` at FB/IG `exp7` origins due to the 6-obs-per-half block rule (`common_rankdiff.py:284–293, 1272–1283`).
  6. **Missing `spec_b=True` on `facebook_a`**, **Goal 1 simulated `pr_ord` mismatch + missing 20-seed bands**, and **`exp2:437` `M²` vs. fair `M(M-1)` CRPS denominator** (to verify on `exp7`).
- **Upward support (why it still clears `10%` by `3–4.5×`):**
  1. **Unscaled jump channel (`common_rankdiff.py:1504, 1661, 1731`):** `P4_gL1.0` as tested scaled *only* diffusive `σ_L`, leaving jumps unscaled — explaining why `FB` overshot while `RC`/`RS` stayed gentle, and meaning the **true single-multiplier `γ_L=1.0` model (scaling both `σ_L` and `jump_c` by `√w_γ`) has not even been tested yet!**
  2. **Strong, monotone theoretical & empirical signal:** exact mixture kurtosis theorem (`3(e^{γ²s²} − 1)` asymptotically nonzero only for static coupling), `16/17` log-rank CRPS wins, and `17/17` tilt dose-response.

---

## 2. Consensus Disposition of Threads B and C

- **Thread B (Dynamic Attention Clock / SV):** **PARK as a model candidate (`5–7%`).** Retract `exp7`'s `SV_base` rejection (`exp7:60–67` overwrote `A3_s2var` slopes/`beta=0`/`lam_exit=0` without refitting). Reopen SV *only* after Thread A resolves — and for empirical stylized-fact claims, first control for the `W4_static_gL1` null (`s_dyn = 0.166`), lag-52 annual seasonality, `ρ` grid-cap ridge (`0.992`), and `1/N` Poisson inheritance in `E = log(1+A)−log(1+N)`.
- **Thread C (External Platforms):**
  - **GitHub (`0.457 / 0.611`):** **WITHDRAW** canonical boundary ratios until `pooled` key extraction, Oct-outage calendar spacing, `HAVING tot >= 5`, and half-year `LIMIT 8500` caps are fixed.
  - **Stack Overflow (`stackoverflow_items`):** Exploratory **`N`-only** production-volume note only (`γ_N = 0.147 [0.120, 0.187]`, 52w blocks 1–2 — not 26w!), disclosing flat bottom-3 strata (`86.5%` of tags), failed weekly intake (`V(52)/V(1) = 1.30`), multi-tag overlap, and exact entity-level Poisson-subtracted `γ_N` (Astra's strata approx: `0.135`). Boundary ratio remains unadjudicated.

---

## 3. Locked Execution Plan (Smallest Decisive Round, Zero Edits to Canonical Files)

1. **Step 0 — Repair & Validate Evaluation Apparatus (`round2_gammaL_clean/`):**
   - Unrestricted training-prefix universe & floors (read directly from `/Volumes/T9` / raw FB cutdown, NOT full-period `4K` cache!).
   - Truth-defined, **forecast-independent** Goal 2 cohort (plus invariance unit test: adding/dropping a competitor leaves `P4` scores byte-identical!).
   - Fair `M(M-1)` CRPS, conditional-on-presence activity scores + censored log-rank CRPS + separate absence Brier, 51-cell `|cov90 − 0.90|`, interval widths, directional tail misses, PIT, and paired entity/week-block uncertainty.
   - Exact `spec_b=True` on `facebook_a`, exact `Gate v1` (5 origins, 20 reps, 2,000 bootstraps, paired split errors & median-consistency coverage), and 20-seed Goal 1 using **simulated permanent rank `pr_ord`** with IQR / 5–95% bands.
   - **Stop/gate check:** Verify the existing `P4` vs `γ_L` signal survives forecast-independent rescoring first!
2. **Step 1 — Identifying Diagnostic (Cross-Period Projection Slope):**
   - Within permanent-rank strata, compute whether early short-run volatility `v̂_i` predicts subsequent long-horizon squared lasting forecast error (`γ̂_proj = Cov(log e²_long, log v̂) / Var(log v̂)`), plus `fit_gamma_L` (explicitly flagging insufficient windows as unidentified) and matched planted checks.
3. **Step 2 — Locked 4-Arm Fully Refit Thread A Comparison (9 Scalars Each):**
   - Enforce **`w_γ = v^γ / E[v^γ]`** under the actual clipped distribution; propagate `w_γ` inside `_model_increment_ratio`, `σ_L0`, `jump_c`, volatility posterior, Kalman `qL`, and `_refine_drift_smooth`.
   - Arms: **`P4` (`γ_L=0`, incumbent)** | **`A1` (`γ_L=1.0`, diffusive only)** | **`A1J` (`γ_L=1.0`, diffusive + jump variance `w_γ`, true single multiplier!)** | **`A½` (`γ_L=0.5`, diffusive only — ablation benchmark)**.
   - **Decision rule:** Promote `A1J` (preferred) or `A1` iff paired 90% UCB `< 0` on aggregate relative `logR-CRPS`, non-worsening aggregate `X-CRPS` and 51-cell `|cov90−0.90|`, `FB`/`IG` `cov90` not materially degraded (`FB h=26 ≥ 0.88`), per-panel `Gate v1` non-inferior (`≤ 0.05` provisional margin), and Goal 1 head share/`RS r1` within `P4` 20-seed bands. Otherwise retain `P4_m3_9sc` and close the branch without retuning.

---

## 4. Council Transcripts
- Stage 1 (blind): [STAGE1_ASTRA_6_3.md](STAGE1_ASTRA_6_3.md), [STAGE1_FABLE_5_2.md](STAGE1_FABLE_5_2.md), [STAGE1_GEMINI_NEON.md](STAGE1_GEMINI_NEON.md)
- Stage 2 (anonymized): [STAGE2_ANON_PACKET.md](STAGE2_ANON_PACKET.md) → [STAGE2_ASTRA_6_3.md](STAGE2_ASTRA_6_3.md), [STAGE2_FABLE_5_2.md](STAGE2_FABLE_5_2.md), and Gemini Neon's response (incorporated above).
