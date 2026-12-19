# Stage 1 Blind Council Review — Gemini Neon (2026-12-19)

**Charge:** Assess whether the Helium push (`llm_fitting/runs/2026-12-19_helium_push/`, commit `6ab4ef2`) is worth pursuing and estimate the probability that this line of reasoning yields a refined model **as good or better than 9-scalar `P4_m3_9sc`** on macro structure, calibrated individual forecasts, and parsimony (continue if `>10%`).

---

## 1. Verdict & Calibrated Probabilities (`0–100%`)

- **Overall `P(refined model ≥ P4_m3_9sc on all 3 goals)` = `62%`** (well above the owner's `>10%` threshold → **PURSUE**, focused tightly on Thread A, with a single bug-fixed diagnostic on Thread B and data-hygiene fixes on Thread C).
- **Split by thread:**
  - **Thread A (`γ_L ∈ (0, 1]` lasting-volatility coupling in 9-scalar `P4`, 0 extra scalars): `60%` probability of matching or beating `P4_m3_9sc`.** Even after stripping out real implementation shortcuts in `exp7`/`exp8` (no parameter/drift refit and a Jensen variance leak at `γ_L = 0.5`), the empirical signal is unmistakable: `P4_m3_9sc` (`γ_L = 0`) exhibits a positive calm-minus-volatile coverage tilt in **17/17** panel×horizon cells (`+1.69` to `+6.95 pp`, mean `+4.03 pp`), proving that entity volatility temperament carries into lasting movement. A properly refit, variance-conserving `γ_L` upgrade (including testing whether `v_i^{γ_L/2}` scales jumps as well as the diffusive core) is the highest-leverage, lowest-complexity move available.
  - **Thread B (Dynamic Attention Clock / SV): `15%` probability as a model extension/replacement beating `P4_m3_9sc`; `~75%` value as an empirical stylized fact.** Crucially, `exp7` **did not run a fair test of SV** because of a severe bug in `SV_base` (`exp7_true_p4_vs_sv_t9.py:60-67`, detailed in §3). Even after fixing that bug, however, a full SV extension faces steep structural headwinds on the 3-goal trade-off: `+2` free scalars (`s_dyn, rho_h`), a second 2D Kalman filter, severe `(s_stat, s_dyn, rho_h)` ridge non-identifiability on 52–95w prefixes (pegging the `rho_h = 0.992` grid edge), and annual seasonality confounding. Its primary value is empirical (explaining residual long-horizon tail persistence) unless a heavily constrained 1-scalar SV surprisingly outperforms a clean `P4 + γ_L`.
  - **Thread C (External platforms — Stack Overflow `γ_N`, GitHub `R̃/c`): `0%` direct model gain (not a model change); `~65%` paper-value if cleaned up.** Stack Overflow's 52-week portfolio exponent (`γ_N = 0.147 [0.120, 0.187]`, tightening to `~0.11` after exact Poisson variance subtraction) is a strong comparative box result *if* its weekly intake-gate failure (`V(52)/V(1) = 1.30 < 2.0`, `med@K = 4/wk`) and multi-tag overlap are disclosed and its failed default boundary adjudication is dropped. GitHub's `mts_boundary_law` result (`0.457 / 0.611`) is currently **unusable as a canonical SI boundary claim** until re-fetched without `HAVING tot >= 5` and `LIMIT 8500` half-year truncation (which directly contaminate the outer ranks).

---

## 2. Three-Goal Scorecard Audit

### Goal 1 — Macro Structure
- **Where `P4_gL0.5` / `P4_gL1.0` win:** Head share (`hshr`) stays flat across all 4 panels (`FB 0.274→0.270/0.276`, `IG 0.396→0.395/0.395`, `RS 0.526→0.522/0.526`, `RC 0.654→0.657/0.662`); `FB t10` (`0.400→0.375→0.350`, emp `0.300`) and `FB r1` (`0.629→0.606→0.588`, emp `0.518`) move toward empirical; `52w Var/IQR²` moves monotonically in the right direction on every panel.
- **Hidden weaknesses & overstatement:**
  - **Head-tail gap closure is modest, not transformational:** Framing `RS 52w Var/IQR²` (`1.137→1.268`) as `+96%` excess tail weight hides that empirical `RS` is `1.767` — `γ_L = 1.0` closes only **21%** of the empirical excess-tail gap on `RS`, **12%** on `RC` (`1.192→1.258` vs `1.927`), **30%** on `FB` (`1.176→1.296` vs `1.574`), and **3%** on `IG 26w` (`1.380→1.388` vs `1.670`).
  - **Unverified head changes:** `RS r1` worsens at `γ_L = 1.0` (`0.152→0.190`, emp `0.057`), and **zero 20-seed IQR/CI bands** are saved or reported (violating the repo's head-band rule), so we cannot separate signal from seed noise on `t10` or `r1`.
  - **Un-refit drift & wrong `pr_ord`:** See §3 — `drift_g` was not re-refined for `γ_L > 0`, and simulated `Var/IQR²` was scored against initial `t=0` rank rather than simulated permanent rank.

### Goal 2 — Calibrated Individual Forecasts & `Gate v1`
- **Verified headline math (`exp7` 17-cell audit):** Table B checks out arithmetically:
  - `P4_gL0.5`: mean `ALL X-CRPS` `-0.273%` (wins `14/17`, worst `+0.07%` at `RC h=26`), `HEAD` `-0.255%` (`15/17`), `logR CRPS` **`-0.276%` (`16/17`)**, `mean cov90` `0.9037→0.8986`, mean tilt `+4.03→+2.58 pp` (`|mean|` `2.68`).
  - `P4_gL1.0`: mean `ALL X-CRPS` `-0.317%` (`14/17`, worst `+0.15%` at `FB h=1`), `HEAD` `-0.225%` (`14/17`, worst `+1.19%` at `FB h=1`), `logR CRPS` `-0.267%` (`16/17`), `mean cov90` `0.8953`, mean tilt `+1.45 pp` (`|mean|` `2.30`).
- **What the aggregate hides (per-panel decomposition):**
  - **>75% of the aggregate X-CRPS gain comes from `reddit_submissions_long` alone** (panel mean `-0.69%` at `γ_L=0.5`, `-0.91%` at `γ_L=1.0`), where `P4_m3_9sc` was over-covering (`93.4–94.6%`, `vol_low = 95.5–96.7%`) so narrowing calm intervals moved coverage toward `90%`.
  - On `reddit_comments_ext` (`-0.02%` / `-0.01%` mean X-CRPS) and `instagram_hm` (`-0.08%` / `-0.11%`), CRPS gains are tiny, though tilt improves cleanly everywhere (`IG h=13`: `+6.63→+4.97→+2.47`; `RC h=52`: `+1.69→+0.51→-0.17`).
  - **Calibration erosion & Facebook overshoot:** `cov90` falls monotonically with `γ_L` across panels because lognormal `v_i` has median `< 1`, pulling `vol_low` down faster than `vol_high` rises (`mean vol_low` `0.9239→0.9121→0.9042` vs `vol_high` `0.8836→0.8864→0.8896`). On `facebook_a h=26`, `P4_gL1.0` collapses `vol_low` coverage to **`0.8465`** (`all = 0.8699`), flipping tilt to **`-4.33 pp`** (worse in magnitude than `P4_m3_9sc`'s `+3.81 pp`), and degrades `FB Gate v1` by `+7.5%` (`0.0934→0.1004`). On `IG h=13`, `cov90` slips further below `90%` (`0.852→0.847`).
  - **`Gate v1` noise & `RC` regression:** `P4_gL0.5` improves mean Gate on `IG` (`0.3056→0.2919`), `RS` (`0.1813→0.1641`, wins `1/5→3/5`), and `RC` (`0.1530→0.1427`, `3/5`), and ties `FB` (`0.0934→0.0948`, `4/5`). `P4_gL1.0` loses a win on `RC` (`3/5→2/5`) and worsens `FB` (`0.1004`). Crucially, split SDs (`0.15` on IG, `0.07` on RC) dwarf the `-0.010` to `-0.017` mean changes and per-split paired errors were not saved.

### Goal 3 — Parameter & Conceptual Parsimony
- **Does `γ_L = 1.0` actually reduce conceptual complexity ("one multiplier instead of two")?** **NOT in the current code!** Look at `common_rankdiff.py:1498,1504,1731`: `v_i^{γ_L/2}` scales **only** diffusive lasting shocks `σ_L`, while **rare permanent jumps (`jump_c`, which carry 39–98% of lasting variance on these panels) remain completely unscaled by `v_i`!** So `P4_gL1.0` as tested still has two different lasting-volatility conventions.
  - That *also* explains why `P4_gL1.0` overshot on `FB` (where `p4_cJ` is small or `0.0`, e.g. `T0=42`) while remaining gentle on `RC`/`RS` (where unscaled jumps absorb a large share of lasting variance).
  - If `γ_L = 1.0` were applied uniformly to **all** innovations (or if a proper refit with `γ_L` inside `_model_increment_ratio` shrinks `jump_c` cleanly), a single universal outlet-tempo multiplier `v_i^{1/2}` genuinely **would** reduce conceptual complexity below `P4_m3_9sc`.
  - Conversely, fixing **`γ_L = 0.5`** is an **un-derived magic constant** (lasting SD `∝ v_i^{1/4}`), chosen post-hoc between `0.0` and `1.0`. The only clean theoretical rationale for `0 < γ_L < 1` is attenuation: when `v_hat` is estimated from 1-week `|dX_1|` and lasting vs. passing log-volatilities are imperfectly correlated (`r < 1`), the optimal linear projection `E[log v_L | log v_pass]` has slope `γ_L < 1`. That would either have to be derived from a declared moment (costing +1 scalar, which `common_rankdiff.py:1272` already supports via `fit_gamma_L=True`) or justified as a cross-platform structural constant only after a clean refit shows whether `γ_L = 0.5` is genuinely distinct from `γ_L = 1.0` once variance is conserved.

---

## 3. Adversarial Code & Statistical Audit (Verified Findings)

1. **Severe bug corrupting `M_SV_clock` in `exp7_true_p4_vs_sv_t9.py:60-67` (invalidates the SV rejection):**
   - Line 59 comments `# Re-estimate smooth sL0 on the variance scale...`, **but lines 60–67 never re-estimate anything.** They copy `a3` (`A3_s2var`, fitted with free `beta`, separate `b_obs != b_xi`, and `lam_exit > 0`) and blindly overwrite `p_sv_base.beta = 0.0`, `p_sv_base.b_obs = p_sv_base.b_xi = p4.b_xi`, `p_sv_base.lam_exit = 0.0` **without refitting `sigma_L0`, `a_xi`, `a_obs`, or recomputing/refining `drift_g`!**
   - Setting `beta = 0` on `a3` without refitting `sigma_L0` inflates head lasting volatility by `exp(+beta * (L_head - L_K))` while leaving `drift_g` calibrated to the old `beta`, `lam_exit`, and no-SV law — AND corrupts `var1_base` in `sv_theory.py:636,658`, biasing the SV Kalman filter's `mu_m + h_m` by rank. This directly explains `SV_gL05`'s blowups (`IG r1 = 0.853`, `IG Gate = 0.464`, `RS Gate = 0.247`, `RC hshr = 0.767`). Helium's conclusion that `M_SV_clock` fails `Gate v1` and `hshr` is therefore **not established** by `exp7`.
2. **Un-refit `P4_gL0.5`/`P4_gL1.0` + silent Jensen variance leak (`exp7:56-57`, `common_rankdiff.py:890,1419-1423`):**
   - `p4_05` and `p4_10` merely mutate `.gamma_L` on `p4` without refitting `_model_increment_ratio` (which hardcodes `gamma_L = 0` at `common_rankdiff.py:890`), `sigma_L0`, `jump_c`, or `drift_g`. Because `γ_L > 0` lowers the model's lasting `IQR/Var` ratio, a true refit will shift variance *out* of `jump_c` and *into* `sigma_L0`.
   - Worse, `CommonState` (`common_rankdiff.py:1419`) normalizes `E[v] = 1`, **not** `E[v^{γ_L}] = 1`. By Jensen's inequality, for `log v ~ N(-0.5 s^2, s^2)`, `E[v^{0.5}] = exp(-0.125 s^2) ≈ 0.90–0.94` for typical `s_vol ≈ 0.7–0.9`. Thus `P4_gL0.5` silently shrinks diffusive lasting variance by **6–10%** in both simulation and Kalman filtering (`qL`), confounding its `RS` CRPS and `cov90` gains.
3. **Missing `spec_b` on `facebook_a` (`exp7:53` vs `round3_frozen_gate.py:36`):**
   - Canonical `facebook_a` pins `sigma_obs(z)` via `spec_b=True`, whereas `exp7`/`exp8` call `pfh.fit_all_arms(X, R, K, floors=floors)` with `spec_b=None`. Internally consistent across arms, but not the exact canonical `facebook_a` `P4_m3_9sc`.
4. **Goal 1 simulated `pr_ord` mismatch & missing bands (`exp7:173`, `exp8:71`, `exp5:56-83`):**
   - Both scripts pass the *empirical* `pr_ord = 1..N` (i.e., simulated initial pre-burn rank, not simulated panel permanent rank) to `e5.g1_metrics(Xs, Rs, pr_ord, K, T)` → `compute_tail_and_within_diagnostics`. Over `13 + 212` weeks, entities drift across bands (and for `A3_s2var` with `lam_exit > 0`, reborn slots retain `pr_ord <= K`!).
   - Goal 1 uses custom single-spacing `e2.compute_boundary_crossing_ratio` rather than canonical `mts_boundary_law.analyse()`, and discards all 20-seed spreads (no IQR/CI bands).
5. **Gate v1 missing paired split & moment breakdowns (`exp7:322-383`, `exp8:79-109`):**
   - Saves only mean/sd across 5 splits; omits per-split errors, paired `P4_gL` vs `P4_m3_9sc` split wins, per-moment error vectors (`dRank1/4/13, RACF1, coll1/5/20`), bootstrap CI coverage, and Wasserstein `w1`.
6. **Unbiased SV audit (`exp1b_sv_bias_fix.py`, `exp1b_sv_bias_fix.json`, `exp8_ne_unbiased.json`) — four overclaims:**
   - **Omitted `W4` null:** Report claims `2.7–7×` the planted null (`0.10–0.12`, from `W1/W2` with `γ_L=0`), silently omitting `W4_static_gL1` where `new_lagged_rank_lag4` still reads **`s_dyn = 0.1657`, `hl = 30.3w`**. Against `W4`, `github_stars/activity` (`0.308/0.313`) are only `1.86–1.89×` and `RC` (`0.377`) is `2.28×`.
   - **Severe ridge non-identifiability:** `rho_h` hits the exact grid ceiling (`0.992`, `hl = 86.3w`) on full `instagram_hm` (`T = 52w`), `RC T0=95`, and `RC reach_E`. Across adjacent `exp7` training prefixes, `dyn_share` swings wildly: `IG` `87% → 24% → 19% → 23% → 28% → 92%`; `FB` `92% → 46% → 48% → 91% → 65% → 37%`.
   - **52-week annual seasonality confounding:** `cov4_lagged` visibly jumps *upward* at lag 52 on `RC` (`0.573→0.595`), `RS` (`0.550→0.563`), `GH Activity` (`0.319→0.343`), and `SO` (`0.004→0.015`). An AR(1) SV fit absorbs entity-specific annual seasonal cycles into slow `rho_h ≈ 0.98–0.99`.
   - **`N` vs `E` "mirror symmetry" denominator illusion (`exp8:47-49`):** Raw `s_dyn` is nearly equal between `N` and `E` on `FB` (`0.493` vs `0.587`) and `RS` (`0.335` vs `0.373`); `dyn_share` looks 2–3× lower for `N` (`13–16%` vs `25–44%`) mostly because `N` has a much larger static spread `s_stat` (`1.126` / `0.870`) in the denominator. Also, `exp8:49` standardizes both `N` and `E` using total-activity rank `R` rather than `N`-rank or `E`-rank.
7. **External platforms (`exp6_canonical_portfolio_and_boundary.py`, `fetch_external_data.py`):**
   - `exp6_canonical_portfolio_and_boundary.py:153-166` looks up nonexistent keys (`"diffs"` / `"by_k"` instead of `"pooled"`), writing `null`/`{}` to `exp6_canonical_portfolio_boundary.json`, where `stackoverflow_items` returned `"not_adjudicated"` at default `pres=0.9`! Table D's boundary numbers come from a separate unscripted dump (`exp6_canonical_boundary_pooled.json`) run with relaxed `pres=0.5`.
   - `stackoverflow_items` **fails Helium's own pre-registered intake gate** (`PROTOCOL_EXTERNAL_PLATFORMS.md` §2.2: `V(52)/V(1) = 1.30 < 2.0`, `raw_med_at_K = 4.0`). Its 52-week portfolio test (`N = 322..40,580/yr`) *does* survive Poisson subtraction (`γ_N` tightens from `0.147` to `~0.11`), though multi-tag overlap (one question increments up to 5 tags) must be noted.
   - `fetch_external_data.py:166-170` fetches GitHub with `HAVING tot >= 5` and `ORDER BY sum(tot) DESC LIMIT 8500` per half-year (even for `github_stars`!), inducing truncation/censoring near `K = 2,000–3,500` that contributes to negative `sigma2` (`-0.00269` at `k=55`) and negative `R_lasting` (`-0.00041` at `k=3500`) in `github_activity_clean`.

---

## 4. Top 3 Decisive Next Steps (Smallest / Highest-Leverage First)

1. **Clean, properly refit `P4 + γ_L` ablation on all 4 canonical panels (with `spec_b=True` on `facebook_a`):**
   - Enforce exact `E[v^{γ_L}] = 1` in `CommonState` and `filter_endpoints`; pass `γ_L` into `_model_increment_ratio` so `sigma_L0` and `jump_c` re-balance cleanly; re-run `_refine_drift_smooth` for each `γ_L`.
   - Test a 2×3 factorial at **0 extra scalars**: `γ_L ∈ {0.0, 0.5, 1.0}` × `{jumps unscaled, jumps scaled by v_i^{γ_L/2}}`, plus `fit_gamma_L=True` (+1 scalar diagnostic, checking whether `s_long / s_vol` lands near `0.5` or varies across platforms).
   - Log **full paired split-by-split `Gate v1`** (per-split wins vs `P4_m3_9sc`, per-moment errors, CI coverage, `w1`), **20-seed Goal 1 with IQR/5–95% bands** using simulated permanent rank `pr_ord`, and 17-cell Goal 2 (`X-CRPS`, `logR CRPS`, `cov90`, tilt).
   - **Falsification / adoption rule:** Promote `P4 + γ_L` (preferring `γ_L = 1.0` single-multiplier if a clean refit fixes `FB` tilt/Gate, otherwise `γ_L = 0.5` only if justified against `fit_gamma_L`) iff it beats or ties `P4_m3_9sc` on paired `Gate v1` across `≥3/4` panels with no `FB` regression, reduces `|tilt|` without dragging `FB`/`IG` `cov90` below `0.87`, and preserves Goal 1 within 20-seed bands.
2. **One clean bug-fixed diagnostic on Thread B (constrained 1-scalar SV + seasonality check):**
   - Fix `SV_base` by building it via `parsimony_fit_helper`'s constrained WLS refit + `_refine_drift_smooth` (for `beta=0`, `shared_slope`, `lam_exit=0`, `c_J=0`) on the mean-square variogram, and fix `rho_h` cross-platform (e.g. `hl = 26w`, eliminating the `rho_h = 0.992` ridge and leaving only 1 extra scalar `s_dyn`, OR `0` net extra scalars if replacing `jump_c`).
   - Run alongside Step 1. If even a properly refit, ridge-free 1-scalar SV still fails `Gate v1` or fails to clearly beat `P4 + γ_L` on Goal 2 + `52w Var/IQR²`, **close SV as a model candidate permanently** and keep it purely as an empirical stylized fact (after adding a lag-52 seasonality control and `N`-rank / `E`-rank standardization check).
3. **Lock down External Platforms (Thread C) cleanly before any paper inclusion:**
   - For **Stack Overflow (`stackoverflow_items`)**: keep **only** the canonical `§2z-dc` 52-week portfolio test (adding the exact Poisson-variance-subtracted `γ_N ≈ 0.11` check and disclosing `med@K = 4/wk`, `V(52)/V(1) = 1.30`, and multi-tag overlap); drop the relaxed-`pres` boundary claim from main/headline tables.
   - For **GitHub**: either re-fetch without `HAVING tot >= 5` and with `LIMIT` large enough to certify `1.42 K` (and sorted by `stars` for `github_stars`) before citing canonical `mts_boundary_law` ratios, or drop GitHub from canonical boundary claims altogether.

---

## 5. Summary Line

**[PURSUE] `P(≥ P4_m3_9sc) = 62%`:** Run a clean, variance-conserving, fully refit `γ_L` ablation on `P4_m3_9sc` (fixing the Jensen variance leak, un-refit `sigma_L0`/`jump_c`/`drift_g`, and missing `facebook_a` `spec_b`, and testing uniform `v_i` scaling on jumps) alongside a single bug-fixed, fixed-`rho_h` diagnostic of `M_SV_clock`, and do not cite GitHub's boundary ratios or `exp7`'s SV rejection until those two code/fetch bugs are corrected.
