# Fresh-Eyes Audit (Gemini Neon): 3-Panel Rival-Model Benchmark

**Scope:** Strictly read-only audit of `rival_models_suite.py`, `rerun_r3_goal2.py`, called helpers in `llm_fitting/common_rankdiff.py`, `round3_gold_benchmark.py`, `parsimony_fit_helper.py`, and `parsimony_ablation_g2.py`, `RIVAL_MODELS_3PANEL_REPORT.md`, `rival_g1_results.json`, `rival_g2_results.json` (plus split JSON consistency), and Suite B of `llm_fitting/SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md`. No sealed data opened, no simulations run, no files edited, no prior audit memos read.

---

## 1. Code Correctness & Interface Integrity

- **[CLEAN / SIGN-OFF] All 9 arms (`M0_R6`, `P4_m3_9sc`, `R0`–`R6`), `rerun_r3_goal2.py`, and `reindex_by_persistent_id`:** Zero remaining code bugs, unit/centering mismatches, double-counted offsets, sign errors, or RNG/seeding collisions.
  - **`M0_R6` & `P4_m3_9sc` (`_fit_m0_and_p4_fast`):** Line-for-line bit-identical to `parsimony_fit_helper.py` (`scale_moment="meta"`, `innov_mode="empirical"`, Spec-B floor subtraction, constrained `sigma_L0` at `beta=0`, joint WLS shared `b_T = b_xi = b_obs`, propagated `jump_c`, `lam_exit=0`, closed-form Atlas drift + 6-step `_refine_drift_smooth`, and identical post-deconvolution drift refinement in Goal 1).
  - **`R3_firm_gabaix` & `rerun_r3_goal2.py` (post-fix verified):** Sign in `sigma_L0` refit at `beta=0.20` (`log(sL2_b) + 2*beta*u_b`) and downward drift `-g_bar = -sigma_L0^2 / (2*S_K)` with lower reflecting barrier `min(lad)` are exact. In `common_rankdiff.py:1780`, `filter_endpoints` already restores `+ last_pmean`, so `L = filt["L_hat"] + c00 * z0` (`rival_models_suite.py:863`) is properly in absolute log-activity units matching `p.L_K`, `floor`, and `expm1(x_obs)`, with `Xc_out = x_cond - med_sim` properly centered. `rerun_r3_goal2.py` matches `run_goal2` identically (origins, cohorts, `M=39`, `sd_o = 9000 + 100*oi`, `df=4` `t90`), asserts `P4_m3_9sc` bit-identity `< 1e-10`, and patched all three Goal 2 JSONs consistently (`rival_g2_results.json` matches both split JSONs identically).
  - **`R0`, `R1`, `R2`, `R4`, `R5`, `R6`:**
    - `R0_rw_raw`, `R1_gibrat_core`, `R4_atlas_smooth`: Clean centering (`_top_k_center[:, 0]`), exact shared layer, and identical 6-step drift polish for `R4`.
    - `R2_ar1_fixedhome`: Variogram NNLS (`[2, 2(1-rho^h)]`) and finite-$n$ AR(1)+white-noise sample-mean variance formula (`lines 410–411`) are algebraically exact; anti-correlated `(mu_m, xi_m)` draw preserves `X_{T0-1}` when observed and restores `+ med_T0` before `expm1` for shares.
    - `R5_neutral_wf`: Rank-$K$ lasting-variance calibration (`c_K = 1/sigma_L^2`, `M_eff = c_K/p_K`), float64-safe multinomial, and tracked/`untracked_mass` split conserve total mass $M$ exactly. *(Minor benign note: Goal 2 line 913 draws an initial multinomial from `p0` at `h=0` before stepping `h=1..max_h`, giving `h=1` variance `~2/c` instead of `1/c`—slightly generous to `R5` at `h=1` and negligible by `h=26, 52`.)*
    - `R6_iniguez_flux`: Exact Eqs. 3–4 calibration (`F`, `o_dot` at `p = K/N = 0.25`) and 4-substep/wk Poisson replacement/uniform-displacement dynamics.
  - **Persistent-ID re-indexing (`reindex_by_persistent_id`) & RNG:** Eliminates slot-reuse artifacts in `gold.structure_stats` for `R5`, `R6`, and `M0_R6` exits while retaining full histories of all kept IDs. Goal 1 seeds (`300 + sd`, `sd=0..19`) and Goal 2 origin seeds (`9000 + 100*oi`, spacing `100 > M=39`) have zero collisions.

---

## 2. Number & Table Verification

- **[BUG / MUST FIX] Numerical discrepancy in Goal 1 `[q05, q95]` bands in `RIVAL_MODELS_3PANEL_REPORT.md` §2 (table transcription bug only — fix directly from `rival_g1_results.json`, NO rerun needed):**
  1. **`R0_rw_raw` has 10 mis-transcribed `[q05, q95]` band cells across all 3 panels** (off by up to `0.08` from `rival_g1_results.json`; its medians and `1/24` in-band count are exact):
     - **FB:** `r1` report `[0.16,0.40]` vs JSON `[0.13,0.48]` (`0.1282, 0.4841`); `hd` `[0.97,1.00]` vs `[0.95,1.00]` (`0.9496, 0.9999`); `dep` `[0.030,0.034]` vs `[0.031,0.035]` (`0.0305, 0.0354`); `t10` `[0.55,0.85]` vs `[0.55,0.86]` (`0.5500, 0.8550`).
     - **RC:** `t10` `[0.53,0.77]` vs `[0.50,0.74]` (`0.4983, 0.7367`); `r1` `[0.13,0.34]` vs `[0.13,0.28]` (`0.1267, 0.2795`); `hd` `[0.99,1.00]` vs `[1.00,1.00]` (`0.9983, 1.0000`).
     - **RS:** `t10` `[0.43,0.74]` vs `[0.50,0.67]` (`0.4983, 0.6700`); `r1` `[0.08,0.26]` vs `[0.06,0.26]` (`0.0614, 0.2585`); `hd` `[0.94,1.00]` vs `[0.95,1.00]` (`0.9496, 0.9963`); `dep` `[0.016,0.017]` vs `[0.016,0.018]` (`0.0160, 0.0176`).
  2. **16 minor 1-ULP double-rounding / half-tie discrepancies in other arms' Goal 1 `[q05, q95]` bands** (values like `0.274559` rounded to 3dp `0.275` then up to `0.28`, plus `M0_R6` FB `r1` `0.625294` written as `0.62` instead of `0.63`):
     - FB: `M0_R6` `r1` `[0.26,0.63]`, `hd` `[0.22,0.27]`; `R2` `t10` `[0.29,0.60]` (`0.2950`); `R3` `r1` `[0.38,0.69]`, `hd` `[0.21,0.25]`; `R4` `r1` `[0.43,0.76]`; `R6` `dep` `[0.174,0.183]`.
     - RC: `M0_R6` `dep` `[0.014,0.015]`; `R6` `hd` `[0.18,0.30]`.
     - RS: `P4` `t10` `[0.07,0.23]` (`0.2350`); `R1` `t10` `[0.16,0.30]` (`0.1650`), `hd` `[0.47,0.66]`; `R4` `t10` `[0.16,0.30]` (`0.1650`), `r1` `[0.08,0.37]`, `dep` `[0.005,0.007]`; `R6` `dep` `[0.062,0.065]`.
     - Also RS empirical `k64-k4` is `+0.0176` (`+0.018` from unrounded `0.179487 - 0.161867`, vs report `+0.017` from rounded `0.179 - 0.162`).
  - **Fix:** Regenerate the three Goal 1 markdown tables directly from `rival_g1_results.json` via format strings (`:.2f` / `:.3f`).
- **[CLEAN / SIGN-OFF] Goal 1 medians, 24-cell in-band counts, both Goal 2 tables (post-fix `R3`, 14-cell vs. 98-cell denominators), and Suite B (`SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md` lines 268–285):** Every single cell, percentage, `cov90` range, `fBrier HD`, and cited prose ratio (`3.4–3.7×`, `2–4.5×`, `5–6×`, `10–25×`, `R3` `RC h1/h4` `+4.8%/+4.1%`, `R6` longest-horizon `fBrier HD` `0.186–0.215` vs `P4` `0.062–0.092`) matches `rival_g1_results.json` and `rival_g2_results.json` identically.

---

## 3. Fairness & Substantive Conclusions

- **[CLEAN / SIGN-OFF] Substantive failure signatures & caveats:** The 3-tier framing (Tier 1 catastrophic non-diffusion/single-timescale `R0`/`R5`/`R6`; Tier 2 long-horizon stationary `R2` collapse; Tier 3 nested continuous-growth `R1`/`R3`/`R4` with `R3` cleanly mirroring Finding 2's platform split), `P4`'s transparent Goal 1 misses, the bundled `P4` vs. `R1`/`R4` qualification cross-referenced to Suite A, and leading with native rank metrics for `R6` are fair, accurate, and PNAS-ready.
- **[WORDING / QUALIFICATION] Two small prose tightenings (no rerun needed):**
  1. **`R5` uncapped branching-process bound (`RIVAL_MODELS_3PANEL_REPORT.md` §5 item 1, line 147):** The reported upper bounds (`+0.00030` FB, `+0.00343` RC, `+0.00219` RS) correspond to averaging total entrant top-$K$ hits across all $T$ weeks rather than only the second-half $[T/2, T]$ window over which `dep_rate` is evaluated (which could at most double the total-top-$K$ rate to `~+0.0006 / +0.0069 / +0.0044`—still **2–8× below empirical** on all three platforms, and still conservative because `dep_rate` scores only established `ord1 <= K//2` incumbents rather than rank-$K$ displacements). Clarify the $T$-week averaging / second-half factor in one phrase so the bound is mathematically airtight.
  2. **Shared layer on `facebook_a` (`RIVAL_MODELS_3PANEL_REPORT.md` §1, line 18):** Briefly note that on `facebook_a` (`spec_b=True`), the shared layer retains the external Spec-B rank-dependent measurement floor with flat excess variance (slightly aiding `R1`/`R3`/`R4` on FB).

---

## 4. Bottom-Line Verdict

| Finding | Classification | Rerun Needed? |
|---|---|---|
| Code correctness, interfaces, units/centering, RNG, `R3` post-fix & `rerun_r3_goal2.py` | **[CLEAN / SIGN-OFF]** | No |
| Goal 2 tables (both), Goal 1 medians & 24-cell in-band counts, Suite B (`SUBSTANTIVE_INSIGHTS`) | **[CLEAN / SIGN-OFF]** | No |
| `R0_rw_raw` Goal 1 `[q05, q95]` bands (10 mis-transcribed cells) + 16 1-ULP double-rounded Goal 1 band cells in `RIVAL_MODELS_3PANEL_REPORT.md` §2 | **[BUG / MUST FIX]** *(table transcription only)* | **No** (regenerate §2 tables from `rival_g1_results.json`) |
| Clarify `R5` branching-bound $T$ vs. $T/2$ window (§5) and FB Spec-B floor in shared layer (§1) | **[WORDING / QUALIFICATION]** | No |

**Summary:** The benchmark code, post-fix `R3` rerun, JSON outputs, Goal 2 tables, and Suite B of `SUBSTANTIVE_INSIGHTS` are **clean and PNAS-ready**. Once the Goal 1 `[q05, q95]` band columns in `RIVAL_MODELS_3PANEL_REPORT.md` §2 are regenerated programmatically from `rival_g1_results.json` (and the two brief wording tightenings applied), the entire 3-panel rival-model benchmark is ready for final sign-off.
