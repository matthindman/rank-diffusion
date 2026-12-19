# Synthesis of Rounds 1–9: Common Rank-Diffusion Model Progress, Substantive Insights, and Open Challenges

**Date:** 2026-11-27  
**Program:** `rank-diffusion` (PNAS-track stochastic modeling of digital attention rank dynamics)  
**Repository state:** `main` at commit `fdaf0be` (`llm_fitting/common_rankdiff.py`, `tests/test_common_rankdiff.py`)  
**Evidence tier:** DEVELOPMENT data only (`facebook_a`, `instagram_hm` via the §2z-c censoring apparatus, `reddit_comments_ext`, `reddit_submissions_long`). **Zero contact with SEALED or EXPOSURE-UNKNOWN datasets** (Reddit 2023–24 bridge, Wikipedia, and YouTube remain untouched).  
**Canonical record:** `llm_fitting/MODEL_STATUS.md` (§2z-dx through §2z-eb) and `llm_fitting/GATE_LEDGER.md`.

---

# Part 1: Executive Synthesis (Human-Readable Overview)

Over nine development rounds—combining our own design cycles with independent passes by OpenAI Astra 6.2 (twice), Claude Fable 5.2, and Claude Opus 5.5—we pursued one core goal: build a unified stochastic model of digital attention worthy of a flagship general-science paper (*PNAS* or equivalent). That requires strong predictive performance for both aggregate rank-size structure and individual endpoint movement alongside real parsimony. Just as importantly, the model must serve the broader mission of a publishable scientific framework: it should **illuminate how digital attention systems work**, **formalize the best current theories into sharp, testable hypotheses**, and **provide a clean foundation** for future theory-building and prediction. For publication, what matters most is not minimizing the raw integer count of estimated scalars at all costs, but **conceptual simplicity, statistical identifiability, and close correspondence between model components and substantively meaningful mechanisms**—with every parameter anchored to a declared moment rather than tuned to scores.

### Predictive and Architectural Progress

Earlier models (`Model A` and `rankdiff_rdm`) relied on ~500 knot-level parameters and suffered from biased heterogeneity estimates, simulated share blowups, ad-hoc starting-ladder scaling, and a one-week forecast misalignment. Across Rounds 1–6, we replaced that stack with one opt-in meta-model (`llm_fitting/common_rankdiff.py`) built around a compact core (`Common-S2`, 12 free scalars, or 11 without jumps) and an optional asymmetry comparator (`Common-S3`, 14–15 scalars):

- **Rounds 1–3 (Unified Core & Clean Measurement):** Built a closed-form core with smooth all-rank balancing drift, bounded empirical innovations, zero-parameter starting-ladder deconvolution, explicit separation of intermittent absence from permanent exit, and a calendar-aligned Kalman filter. Independent reviews by Fable 5.2 and Astra 6.2 fixed finite-ensemble coverage (`M=39` order statistics), ruled out a Markov decline state via permutation nulls, and fixed cross-tier buffer drift (nearly halving Reddit Submissions error).
- **Round 4 (Astra 6.2 — Robust Volatility Filtering):** A 41-point conditional-median volatility posterior (zero added scalars) insulated forecasts from rare bursts, dropping Facebook `Gate v1` error to `0.084` (`Model A: 0.103`) and Submissions `S3` 36% to `0.198`.
- **Round 5 (Fable 5.2 — Heavy-Tailed Lasting Change):** Fable showed that total-to-IQR variance ratios stay strongly elevated out to 13–52 weeks on all four panels, exposing a core-vs-tail divide: calibrating strictly to typical movement (`Track A`) left weekly top-$K$ exits `29%–68%` too low. Splitting lasting variance into a diffusive core plus rare jumps drove Reddit Comments `S2` to `0.096` and Submissions `S2` to `0.196`, though shrinking short-lag variance under-dispersed Meta panels and hurt `S3`.
- **Round 6 (Adopted Champion):** Keeping mean-square short-lag calibration intact while splitting *only* lasting variance into a diffusive core plus rare Gaussian jumps (`2%/week` convention, capped at rank $K$) delivered the best balance. On exact frozen `Gate v1` (`5 × 20` rolling development splits), `Common-S2` reaches `0.089` on Facebook (`Model A: 0.103`), `0.306` on Instagram (persistence `0.869`, 80% coverage vs. `Model A`'s `0.257` at 60%), `0.113` on Reddit Comments (`Model A: 0.123`, 5/5 wins), and `0.178` on Reddit Submissions (`Model A: 0.188`, behind persistence `0.165`)—matching the ~500-parameter benchmark with a >30× simpler structure. Across 17 platform-horizon cells, it beats rank-bin baselines 17/17 times on log-rank CRPS and head Brier, beats EWMA 15–16/17 times on analytical MAE, and achieves well-calibrated 90% coverage (`0.88–0.91` on FB/IG/Comments; `0.92–0.94` on Submissions).

Rounds 7 (Astra 6.2), 8 (Opus 5.5), and 9 (lag weighting, rank-scaled `S3`, and two-timescale passing waves) stress-tested this champion; every extension traded one objective against another, placing Round 6 squarely on the development Pareto frontier.

### Substantive Insights About Digital Attention (Companion Dossier)

Five publication-grade findings vetted in `llm_fitting/SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md` anchor what the model must explain and test:

1. **Random growth with heavy-tailed lasting change:** Mature platforms confirm rank-by-rank random growth (`96%–99%` crossing exits on FB/Reddit; crossing ratio `0.94 [0.86, 1.04]`), yet long-run change is strongly heavy-tailed (`Var/IQR² = 1.6×–2.3×` at 52w), creating a core-vs-tail trade-off between individual forecasts and collective churn.
2. **Weak diversification & ladder geometry:** On Reddit, neither item volume ($\gamma_N = 0.065\text{–}0.078$) nor per-item engagement ($\gamma_E = 0.042\text{–}0.120$) diversifies like independent items (`0.50`); communities move as correlated units, and flatter head geometry (`+0.061`) drives faster head turnover on Facebook and Comments.
3. **Reddit decline asymmetry & production-structure split:** Large Reddit declines persist ~3× more strongly above the homogeneous null than large gains (`D = +0.132 / +0.222`, positive at all 6 origins, surviving cluster bootstraps and collapse exclusion), contrasting with Facebook's matched-date clamped-zero drift / excess reversion ($z \approx -5$). Meanwhile, lasting variance runs through per-item reach $E$ (`63%–74%`) on single-producer Meta pages versus item volume $N$ (`65%–77%`) on multi-contributor Reddit communities.
4. **Rank is not concentration:** `r/AskReddit` held #1 in `209/213` weeks while its share fell `11.3% → 4.9%`, and Submissions' re-selected top 78 fell `50.2% → 34.0%` (newcomers replacing `36%` vs. `~100%` stationary), running entirely through posting volume (`22.4% → 8.7%`) while karma/post *rose* (`2.25× → 3.92×`).
5. **Persistent volatility temperament & non-exponential relaxation:** Within fixed rank tiers, past volatility predicts `2.85×–3.85×` higher next-half weekly variance across all four panels (`r = 0.24–0.32` with forecast-miss size out to a year), while pooled transient variograms deviate systematically from single-exponential decay.

### Remaining Challenges for the Research Council

Before freezing a held-out protocol for untouched datasets (Reddit 2023–24, YouTube, Wikipedia), five tensions invite fresh thinking—including whether **2–3 additional theoretically motivated parameters** (or replacing ad-hoc conventions with cleaner mechanisms) could yield both better predictions and a far more coherent, hypothesis-testing paper:

1. **The `S2`–`S3` split and D11 collinearity wall:** `S2` wins on boundaries, short-lag CRPS, and `Gate v1`, while `S3` captures Reddit persistence, asymmetry, and 52w Submissions head share-shift ordering (`r = +0.81` vs. `-0.44` for `S2`)—yet `S3`'s bandwise subtraction zeroes 5–6/7 Reddit bands (Opus D11) and surges overshoot boundaries and turnover.
2. **Ad-hoc conventions vs. clean theory:** `λ_J = 0.02/wk`, `hl_d = 52w`, and inheriting `b_xi` for jumps are conveniences rather than identified mechanisms (`h ≤ 52` does not even separate permanent jumps from ~1-yr surges).
3. **Linear Gaussian filtering in a non-Gaussian world:** Forecasts still smear discrete jumps and one-sided surges through a linear Gaussian Kalman filter with a rank-blind volatility prior.
4. **Unexplained tail asymmetries:** Relative to its own `S2` null, Instagram shows *gains* sticking strongly (`+0.113` excess vs. `+0.030` on falls; `D = -0.087`), reversing Reddit's sign, while Reddit shows residual decline leverage (`1.11–1.13` vs. `S3`'s `0.89`).
5. **Connecting equations directly to paper-level theory:** How best to formalize and test production structure ($N$ vs. $E$), volatility temperament, asymmetric memory, and stationary-vs-secular shifts without overfitting our four development panels.

Part 2 equips incoming AI brainstormers and council members with the exact equations, benchmarks, dead-end registry, and diagnostic anatomy needed to chart the highest-value path forward.

---

# Part 2: Technical Briefing & Context Packet for AI Models (Brainstorming & Research Council)

> **Target audience:** Frontier AI agents performing (Phase A) independent generative brainstorming and (Phase B) structured research-council critique/synthesis.  
> **Operating contract:** Every number below is verified against `llm_fitting/MODEL_STATUS.md` (§2z-dx–§2z-eb), `llm_fitting/GATE_LEDGER.md`, `llm_fitting/common_rankdiff.py` (`fdaf0be`), and the archived benchmark JSONs. Do NOT fabricate numbers, do NOT assume sealed data is accessible, and do NOT re-propose mechanisms in Section 6 (Dead-End Registry) unless you explicitly break the documented failure mechanism.

---

## 1. Mission, Non-Negotiable Constraints, and Hard Boundaries

### 1.1 Publication Mission & Four-Part Objective Function
Our overarching goal is a **high-quality, publishable general-science paper (*PNAS* or equivalent)**—not a Kaggle leaderboard entry. We want a model that is as predictive as possible (for both aggregate structure and individual endpoint movement) and as parsimonious as possible, **in service of scientific understanding, theory formalization, hypothesis testing, and an extensible framework for future research.** Specifically, optimize on **DEVELOPMENT** data before freezing a single pre-registered protocol for held-out confirmation:
- **Goal 1 (Aggregate Structure):** Reproduce cross-scale turnover (`top10`, `K/64`, `K/16`, `K/4`), weekly rank-1 occupant churn, ladder spans (`r=1, K/64, K/16, K/4`), arithmetic head shares (`K/64` share of top-$K$ total, with zero `expm1` blowups), Fernholz/Atlas boundary crossing ratios ($\approx 1.00$), canonical departure decomposition (immediate crossing vs. absent-returning-within-13w vs. terminal/$>13$w), gapped persistence $\rho$, faller-minus-riser asymmetry $D = p_{\text{fall}} - p_{\text{rise}}$, 10-decile hook $E[y \mid x\text{ decile}]$, third-moment anatomy $(\mu_{21}, \mu_{12})$, and volatility leverage.
- **Goal 2 (Individual Endpoint Movement & Share Shifts):** Accurately forecast individual entities' relative log-levels $\tilde{X}_{i,T_0+h}$, coarsened log-ranks $\log R_{i,T_0+h}$, arithmetic audience-share shifts $\Delta s_i$ among top-$K/16$ head entities, and top-$K/16$ retention probabilities (fair head Brier) across strictly calendar-aligned horizons $h \in \{1, 4, 13, 26, 52\}$ weeks — **plus** the frozen pooled displacement adoption gate (`Gate v1`).
- **Goal 3 (Conceptual Simplicity, Theoretical Coherence & Unified Meta-Framework):** One core equation set across all platforms (zero platform-name switches). Lower parameter count is better *all else equal*, **but for publication, conceptual simplicity matters far more than shaving 1–2 scalars off an integer count.** Every component should correspond cleanly to a substantively meaningful mechanism that domain experts recognize, be identifiable from a declared moment, and avoid fragile ad-hoc conventions. Adding 1–3 theoretically motivated parameters (or replacing awkward fixed conventions with cleaner identifiable terms) that activate via a declared moment where present and zero out cleanly where absent is explicitly encouraged **when it simultaneously improves predictive performance AND yields a more coherent, hypothesis-testing scientific model.**
- **Goal 4 (Substantive Utility & Extensibility for the Paper):** The model should sharpen—not obscure—the paper's core empirical findings (see companion `llm_fitting/SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md`), allow direct formal tests of competing theories (e.g., random growth vs. persistent drift vs. fading surges; production-structure $N$ vs. $E$; diversification vs. ladder geometry; stationary vs. secular concentration shifts), and serve as a clean platform for follow-on work across new digital ecosystems.

### 1.2 Hard Methodological Invariants (`AGENTS.md`)
1. **No score tuning:** Every free scalar must be identified in closed form (or via an exact moment condition / independent instrument) from training-window data. Nothing is tuned to `Gate v1`, `CRPS`, `cov90`, `D`, or Goal 1 scorecards.
2. **Permanent-rank stratification only:** Always estimate and stratify by absence-penalized permanent rank ($\bar{r}_i = T^{-1}\sum_t [R_{it} \text{ if obs else } (N_t+1)]$), NEVER current rank.
3. **Rolling-origin movement gate (`Gate v1`) decides adoption**, paired with the Gold Benchmark (`Goal 1` + `Goal 2 M=39` + `OOP`) to prevent metric gaming (Round 9 `R9-B` proved a candidate can sweep `Gate v1` 4/4 while failing Goal 2 `X CRPS` 5W/12L).
4. **Frozen baselines & sealed wall:** Never edit `minimal_rankdiff.py`, `rankdiff_kalman.py`, `rankdiff_rdm.py`, `Python/rankdiff`, `R/rankdiff`, or touch `SEALED`/`EXPOSURE UNKNOWN` paths (`Reddit 2023–24 bridge` on WD, `Wikipedia` on `/Volumes/T9`, `YouTube`).
5. **Development-data caveats (important for interpreting residuals):**
   - The four anonymous DEVELOPMENT caches (`facebook_a`, `instagram_hm`, `reddit_comments_ext`, `reddit_submissions_long`) have shape `(T, N=4K)` built using full-panel `4K` universe membership, and Facebook's daily replication noise floor (`Spec-B`) is cached over Era A. Within every rolling origin `T0`, all model parameters, permanent ranks, and filters use strictly `X[:T0]`, `R[:T0]`.
   - `instagram_hm` (`T=52`, `K=10,000`) is the §2z-c censoring-apparatus panel ("of `a`-matching activity"); raw Instagram is a negative control only.

---

## 2. Exact Mathematical Specification of the Round 6 Champion (`fdaf0be`)

Source of truth: `llm_fitting/common_rankdiff.py` (`CommonParams`, `estimate_common`, `CommonState`, `_volatility_posterior`, `filter_endpoints`, `forecast_endpoints`).

### 2.1 Generative Meta-Equation (Weekly Step $t \to t+1$, Universe Size $N = 4K$)

Let $z_{it} = \log\left(\text{clip}\left(\frac{\text{rank}(L_{it}) - 0.5}{N}, 10^{-6}, 1\right)\right)$ and $z_K = \log\left(\frac{K - 0.5}{N}\right)$.

**Observation equation (when observed, $O_{it} = 1$):**
$$X_{it} = L_{it} + \xi_{it} + \underbrace{s_{\text{sc}}(z_{it})\,(s_{it} - \bar{s})}_{\text{active iff } \text{asymmetry}=\text{True}} + \sigma_{\text{obs}}(z_{it})\,\sqrt{v_i}\,\eta^{\varepsilon}_{it}$$

**Latent state transitions:**
$$L_{i,t+1} = L_{it} + g(z_{it}) + \sigma_L(L_{it})\,v_i^{\gamma_L/2}\,\eta^{L}_{it} + \underbrace{B^{J}_{it}\,\sigma_J(z_{it})\,Z^{J}_{it}}_{\text{active in S2 meta iff gap}>0.20} + \underbrace{d_{it}}_{\text{active in S3 iff } \hat{\sigma}_d>0}$$
$$\xi_{i,t+1} = \phi\,\xi_{it} + \sqrt{V_\xi(z_{it})(1-\phi^2)}\,\sqrt{v_i}\,\eta^{\xi}_{it}$$
$$s_{i,t+1} = \rho_s\,s_{it} + B^{s}_{it}\,\mu_s\,\min(E_{it}, 5), \qquad B^{s}_{it} \sim \text{Bern}(\lambda_s),\; E_{it} \sim \text{Exp}(1)$$
$$d_{i,t+1} = \rho_d\,d_{it} + \sigma_d\sqrt{1-\rho_d^2}\,\zeta_{it}, \qquad \rho_d = 2^{-1/52}\;(\text{fixed }\text{hl}_d = 52\text{w}),\; \zeta_{it} \sim \mathcal{N}(0,1)$$

**Smooth functional profiles:**
- Lasting diffusive SD: $\sigma_L(L) = \sigma_{L0}\exp\bigl(-\beta\,\text{clip}(L - L_K, u_{\text{lo}}, u_{\text{hi}})\bigr)$ with default $\gamma_L = 0$ (proven optimal by Stage 2 ablation).
- Passing AR(1) variance: $V_\xi(z) = \exp\bigl(2\,\text{clip}(a_\xi + b_\xi(z - z_K), -6, 3)\bigr)$.
- Weekly observation/burst SD: $\sigma_{\text{obs}}(z) = \exp(a_{\text{obs}} + b_{\text{obs}}(z - z_K))$, or when daily replication floor (`Spec-B`) is provided, $\sigma_{\text{obs}}(z) = \sqrt{\sigma_{\text{floor}}(z)^2 + \sigma_{\text{excess}}(z)^2}$ (exact lower bound, enforcing $\sigma_{\text{obs}}(z) \ge \sigma_{\text{floor}}(z)\,\forall z$).
- Rare permanent jumps (`scale_moment="meta"`, `asymmetry=False`): $B^J_{it} \sim \text{Bern}(\lambda_J)$ with fixed $\lambda_J = 0.02/\text{wk}$, $Z^J_{it} \sim \mathcal{N}(0, 1)$, and $\sigma_J(z) = \sqrt{c_J}\,s_{\text{sc}}(z)$, where $s_{\text{sc}}(z) = \exp(b_\xi^+\,\text{clip}(z - z_K, -8, 0)) / \sqrt{1/(1+2b_\xi^+)}$ is **capped at rank $K$ ($dz \le 0$)** so buffer ranks $K..4K$ never explode.
- Persistent entity volatility heterogeneity: $v_i = \exp(s_{\text{vol}}\,\text{clip}(Z_i, -2.5, 2.5)) / \text{mean}(\cdot)$, normalized to $E[v_i] = 1$.
- Bounded empirical standardized innovations $\eta$: drawn i.i.d. from a deterministic 4096-point quantile grid (`0.05%..99.95%`) of per-entity standardized 1-week increments of present top-$K$ entities (symmetrized `[q, -q]` when `S3` surges are active to prevent skew double-counting).
- Intermittency vs. permanent attrition: weekly non-terminal absence $\text{logit}\,p_{\text{abs}}(z) = a_{\text{abs}} + b_{\text{abs}}(z - z_K)$ sets $X_{it} = \text{NaN}$ without killing entity ID; permanent exit occurs only at latent rank $> K$ with weekly hazard $\lambda_{\text{exit}}$, rebirthing a new ID from the bottom 20% observed level pool (`bottom_pool`) with $\xi=0, s=0$ and fresh $(v_i, d_i)$.
- Balancing drift $g(z)$: initialized from the closed-form Atlas balance law $g(k) = -\frac{d}{dk}\bigl[k\,\frac{\sigma_{L,\text{tot}}^2(k)}{2S_k}\bigr]$ (using **total** weekly lasting variance $\sigma_L^2 + \lambda_J \sigma_J^2$), then refined by 6 damped fixed-point iterations (`_refine_drift_smooth`) projected onto a 7-knot piecewise-linear basis in $\log r$ across $r = 1..N$ (no rank-20 freeze).
- Starting ladder $L_0$: zero-parameter order-statistic deconvolution (`deconvolve_starting_ladder`, 5 iterations) matching the simulated first-block sorted mean ladder to observed `ladder_obs` relative to rank $K$.

### 2.2 Exact Parameter Count & Moment-Identification Map

| Component | Free Scalars | Exact Identifying Moment (Zero Score Tuning) | Status in R6 Default |
|---|---:|---|---|
| $\sigma_{L0}, \beta$ | 2 | WLS log-linear fit of bandwise lasting variance $s_{L,b}^2$ vs. $L_b - L_K$ across 7 inside-$K$ permanent-rank octaves (`w_oct = min(n_b, 100)`), from within-band Bessel-demeaned variogram $D_b(h) = 2\sigma_{\text{obs},b}^2 + 2V_{\xi,b}(1-\phi^h) + s_{L,b}^2 h$ over $h=1..\min(52, T/2)$ | Core (`S2` & `S3`) |
| $\phi$ | 1 | Pooled NNLS profile over `PHI_GRID = [0.05..0.96]` minimizing sum of normalized per-band variogram SSEs (uniform lag weights $w_h = 1$) | Core (`S2` & `S3`) |
| $a_\xi, b_\xi$ | 2 | Octave-weighted log-linear WLS of $\frac{1}{2}\log V_{\xi,b}$ vs. $z_b - z_K$ | Core (`S2` & `S3`) |
| $a_{\text{obs}}, b_{\text{obs}}$ | 2 | Octave-weighted log-linear WLS of $\frac{1}{2}\log \sigma_{\text{obs},b}^2$ (or excess over Spec-B floor) vs. $z_b - z_K$ | Core (`S2` & `S3`) |
| $s_{\text{vol}}$ | 1 | Split-half covariance $\sqrt{\max(\text{Cov}(r_1, r_2), 0)}$ of $\log\widehat{\text{Var}}_1(\Delta X_1), \log\widehat{\text{Var}}_2(\Delta X_1)$ residualized on quadratic in $z_i$ (exact 0 bias at $s_{\text{vol}}=0$) | Core (`S2` & `S3`) |
| $a_{\text{abs}}, b_{\text{abs}}$ | 2 | WLS logit regression of active-span non-terminal weekly absence rate vs. $z_b - z_K$ | Core (`S2` & `S3`) |
| $\lambda_{\text{exit}}$ | 1 | Terminal disappearance hazard in bottom buffer (`pr_ord > K`, absent in final `min(13, T//5)` weeks) | Core (`S2` & `S3`) |
| $c_J$ (`jump_c`) | +1 (0 if inactive) | Band-weighted lasting-variance gap $\sum w_b \max(s_{L,\text{var},b}^2 - s_{L,\text{rob},b}^2, 0) / \sum w_b s_{\text{sc}}(z_b)^2$ divided by fixed $\lambda_J = 0.02$; active iff `asymmetry=False` and `gap_share > 0.20`. Robust core $s_{L,\text{rob},b}^2$ comes from matching model IQR to data IQR over $h = 1..13$ ($\phi$ pinned) via 3 deterministic MC fixed-point steps; diffusive lasting variance clamped to $\text{clip}(s_{L,\text{rob},b}^2, 0.15 s_{L,\text{var},b}^2, s_{L,\text{var},b}^2)$ | **Active in `S2` (`scale_moment="meta"`)** -> **12 sc** (11 if inactive) |
| $\lambda_s, \mu_s, \text{hl}_s$ | +3 (0 if inactive) | Marginal single-horizon additive cumulants $\kappa_3(\Delta_h X)$ & $\kappa_5(\Delta_h X)$ over $h \in \{4,8,13,20,26,39,52\}$ using exact capped-exponential ($C=5$) moments `CAP_M1..M5` and `SURGE_HL_GRID = [8,13,26,39,52]`; capped so surge variance $\le 0.35\,\text{med}\,D(h)$. **Never uses $D, p_{\text{fall}}, p_{\text{rise}}$.** | **Opt-in `S3` (`asymmetry=True`)** |
| $\sigma_d$ | +1 (0 if inactive) | Closed-form gapped window-change covariance $\text{Cov}(x, y)$ (stratum-demeaned on `K/16, K/4, K`; $W=13, H=52, g=13$ for $T\ge 160$, $W=4, H=26, g=4$ for $75\le T<160$; returns 0 if $T<75$), net of exact analytical $\xi$ and surge $s$ covariances, divided by $G_{\text{drift}}(\rho_d)$. Fixed $\text{hl}_d = 52$w. | **Opt-in `S3` (`asymmetry=True`)** -> **14 sc (FB/IG), 15 sc (Reddit)** |

**Fixed cross-platform conventions (not fitted per panel):** `gamma_L = 0.0`, `ROBUST_H_MAX = 13`, `JUMP_LAM_FIXED = 0.02` (`0.01` in opt-in `"robust"`), `JUMP_MIN_SHARE = 0.20`, `SURGE_EXP_CAP = 5.0`, `DRIFT_HL_FIXED = 52.0`, 15% diffusive lasting floor (`0.15 * sL2_var`), 35% surge variance budget cap.  
**Non-free empirical inputs (0 free parameters):** observed starting ladder `ladder_obs`, `bottom_pool`, 4096-point `innov_pool`, 7-knot refined balancing drift `drift_g`, and (on FB) `Spec-B` daily floor.

### 2.3 Inference, Filtering, and Forecasting (`filter_endpoints`, `forecast_endpoints`)
1. **Centering:** Every training week is centered by `_top_k_center(X_tr, R_tr, K)` = median of $X$ among currently top-$K$ entities (immune to `K..4K` buffer compositional drift).
2. **Robust entity volatility posterior (`_volatility_posterior`, adopted from Astra R4, 0 scalars):** For each entity with $\ge 4$ observed 1-week differences, computes observed $\text{median}(|\Delta X_1|)$. Evaluates a 41-point lognormal prior grid $\log v \in [-2.5 s_{\text{vol}}, +2.5 s_{\text{vol}}]$ against the model's exact simulated 1-week increment distribution (including non-scaling lasting diffusion $\sigma_L^2$, jumps, surges, drift, and $\sqrt{v}$-scaled passing + observation noise), using asymptotic median order-statistic SE $1 / (2 m f(m) \sqrt{n/2})$. Returns posterior mean $\hat{v}_i$ and posterior log-SD `post_s_v`.
3. **Vectorized exact linear Gaussian Kalman filter:**
   - `S2`: 2-state $[L, \xi]$ with process variance $q_L = \sigma_L^2 + \lambda_J \sigma_J^2(z_i)$, $q_\xi = V_\xi(z_i)(1-\phi^2)\hat{v}_i$, $R_{\text{obs}} = \sigma_{\text{obs}}^2(z_i)\hat{v}_i$, exact first-observation initialization $P_{12} = -V_\xi\hat{v}_i$.
   - `S3`: 4-state $[L, \xi, d, s_{\text{obs}}]$ with $H = [1, 1, 0, 1]$, exact first-observation cross-covariances $P_{01} = -V_\xi\hat{v}_i$, $P_{03} = -V_{s,\text{obs},i}$.
   - **Analytical point forecast:** $\hat{X}_{i,T_0+h} = \hat{L}_i + \phi^h \hat{\xi}_i + \frac{1-\rho_d^h}{1-\rho_d}\hat{d}_i + \rho_s^h \hat{s}_{\text{obs},i}$ (omits future balancing drift $g(z)$).
4. **Calendar-aligned ensemble rollout (`forecast_endpoints`):** Step $h=1$ is strictly week $T_0$ (one week after last training week $T_0 - 1$, fixing the legacy `rankdiff_kalman.py` off-by-one bug). Draws initial state from Cholesky of posterior $P$, draws $v_{\text{init}}$ from mean-preserving lognormal posterior around $\hat{v}_i$, clamps $s_{\text{init}} \ge 0$ without shifting $L_{\text{init}}$, rolls `CommonState.step()` forward, and computes `med_K` and total arithmetic activity `tot_K` over **all currently present top-$K$ slots including reborn competitors** before masking exited original IDs.

### 2.4 Exact Full-Panel Fitted Parameter Atlas (Round 6 Champion, `fdaf0be`)

| Panel ($T, N, K$) | Arm (sc) | $\sigma_{L0}$ | $\beta$ | $\phi$ | $a_\xi, b_\xi$ | $a_{\text{obs}}, b_{\text{obs}}$ | $s_{\text{vol}}$ | $a_{\text{abs}}, b_{\text{abs}}$ | $\lambda_{\text{exit}}$ | Jump / Surge / Drift |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **`facebook_a`** (`86, 14k, 3.5k`, Spec-B) | **S2 (12)** | `0.0761` | `-0.009` | `0.84` | `-0.78, +0.08` | `-0.83, +0.12` | `0.745` | `-4.59, +1.43` | `0.00036` | `gap=0.472, lam_J=0.02, sd_J(K)=0.578` |
| | **S3 (14)** | `0.1136` | `+0.076` | `0.84` | `-0.81, +0.08` | `-0.83, +0.12` | `0.745` | `-4.59, +1.43` | `0.00036` | `s_lam=0.00096, mu=1.346, hl=52w, Vs=0.127; sig_d=0` |
| **`instagram_hm`** (`52, 40k, 10k`, §2z-c) | **S2 (12)** | `0.0455` | `+0.386` | `0.93` | `-0.51, +0.05` | `-0.16, +0.12` | `0.759` | `-2.49, +0.76` | `0.00010` | `gap=0.977, lam_J=0.02, sd_J(K)=0.475` |
| | **S3 (14)** | `0.0954` | `+0.416` | `0.89` | `-0.80, +0.05` | `-0.17, +0.12` | `0.759` | `-2.49, +0.76` | `0.00010` | `s_lam=0.01113, mu=0.776, hl=39w, Vs=0.366; sig_d=0*` |
| **`reddit_comments_ext`** (`213, 50k, 12.5k`) | **S2 (12)** | `0.0742` | `+0.110` | `0.93` | `-0.84, +0.06` | `-1.13, +0.12` | `0.692` | `-4.24, +2.50` | `0.00027` | `gap=0.544, lam_J=0.02, sd_J(K)=0.425` |
| | **S3 (15)** | `0.0767` | `+0.226` | `0.84` | `-0.87, +0.06` | `-1.46, +0.13` | `0.692` | `-4.24, +2.50` | `0.00027` | `s_lam=0.00127, mu=1.436, hl=52w, Vs=0.191; sig_d=0.00956` |
| **`reddit_submissions_long`** (`212, 20k, 5k`) | **S2 (12)** | `0.0724` | `+0.059` | `0.93` | `-1.01, +0.17` | `-1.22, +0.22` | `0.718` | `-6.31, +1.40` | `0.00010` | `gap=0.387, lam_J=0.02, sd_J(K)=0.413` |
| | **S3 (15)** | `0.0577` | `+0.000` | `0.89` | `-1.21, +0.10` | `-1.11, +0.30` | `0.718` | `-6.31, +1.40` | `0.00010` | `s_lam=0.00139, mu=1.228, hl=52w, Vs=0.153; sig_d=0.00918` |

*\*On Instagram ($T=52 < 75$), $\sigma_d = 0$ is **unidentified**, not an empirical null. On Facebook ($T=86 \ge 75$), net drift covariance is empirically negative ($z \approx -5$), contrasted with matched-length 86w Reddit cuts recovering $\hat{\sigma}_d = 0.0085\text{–}0.0107$.*

---

## 3. Exact Evaluation Harness Specification (`benchmark_candidate.py`)

Any new proposal must be scored through `llm_fitting/runs/2026-11-25_common_model/benchmark_candidate.py` (strictly apples-to-apples):
1. **Exact Frozen `Gate v1` (`round3_frozen_gate.py`, calling `rankdiff_kalman.py`'s frozen functions):**
   - 5 rolling origins $\times$ 20 simulation reps, 2,000 bootstrap draws, `MOM_FLOOR = 0.02`.
   - Scores 7 survivor-conditional top-100 displacement/collision moments (`dRank1, dRank4, dRank13, RACF1, coll1, coll5, coll20`) by mean relative error against empirical test windows (excluding moments below `MOM_FLOOR`), plus median-in-bootstrap-CI consistency (`%`) and wins vs. historical-mobility ("persistence") baseline.
2. **Gold Benchmark (`round3_gold_benchmark.py`):**
   - **Goal 1:** 20 paired seeds simulating full panel length from deconvolved `L0` (plus entity-cluster 90% CIs on empirical $\rho, D$).
   - **Goal 2:** 5 rolling origins $\times$ `M = 39` ensemble members on a single truth-defined cohort across all models. Exact distribution-free 90% interval $[x_{(2)}, x_{(38)}]$ ($36/40 = 0.9000$ nominal, verified by Gaussian oracle: `cov90 = 0.8985`, `pit_sd = 0.2895` vs. theoretical `0.2887`). Scores `X CRPS`, analytical `Kalman MAE` vs. train-tuned `EWMA` and `no_change`, `cov90`, `PIT SD`, coarsened `logR CRPS` vs. `rank_bin` and `no_change`, `fair head Brier` (top-$K/16$ retention among top-$K/4$) vs. `rank_bin`, and top-$K/16$ arithmetic `head share-shift MAE (ppm)` & correlation vs. `zero_shift` and `EWMA`.
   - **True Out-of-Period Transfer (`OOP`):** Fit on 2019–20 (first 104 weeks of Reddit), roll forward 2021–22 (20 seeds) with zero 2021–22 information.

---

## 4. Nine-Round Evolution & Full Quantitative Scorecards

### 4.1 Round-by-Round Trajectory (Exact Frozen `Gate v1`, Lower Is Better)

| Round (Author, §) | Key Mechanism / Change | `facebook_a` S2 / S3 | `instagram_hm` S2 / S3 | `reddit_comments` S2 / S3 | `reddit_submissions` S2 / S3 | Decision & Takeaway |
|---|---|---:|---:|---:|---:|---|
| **Baselines** (`GATE_LEDGER`) | Persistence / Frozen `Model A` (~500p) / `RDM′` | `0.147` / `0.103` / `0.123` | `0.869` / `0.257` / — | `0.158` / `0.123` / `0.130` | `0.165` / `0.188` / `0.183` | Reference benchmarks |
| **R1–R2** (Antigravity, §2z-dx) | Initial 11-sc S2 & 14–15-sc S3 (pre-variogram-fix) | *(expl. harness)* | *(expl. harness)* | *(expl. harness)* | `0.603 / 0.527` *(first exact gate)* | Built core + S3; Fable/Astra R1 reviews caught M=20 bug & buffer drift |
| **R3** (Antigravity, §2z-dy, `ccb4e85`) | Exact $\kappa_5/\kappa_3$, `hl_d=52w`, within-band variogram demeaning, `med_K` centering, `M=39` | `0.105 / 0.108` | `0.296 / 0.360` | `0.129 / 0.098` | `0.346 / 0.310` | **Baseline commit `ccb4e85`**; halved Subm error; best R3 Comm S3 |
| **R4** (Astra 6.2, §2z-dz, `e720db3`) | **Adopted** 41-pt conditional-median `_volatility_posterior` (0 sc); rejected `_surge_direction_check` | `0.084 / 0.091` | `0.282 / 0.304` | `0.134 / 0.124` | `0.263 / 0.198` | **ADOPTED filter** (beats Model A on FB, matches on Subm S3, 100% cov) |
| **R5** (Fable 5.2, §2z-dz, `e720db3`) | **Opt-in** `S2+J` (`scale_moment="robust"`, 12 sc: `h<=13` IQR core + `0.01/wk` Laplace jumps) | `0.093 / 0.107` | `0.344 / 0.274` | **`0.096`** `/ 0.130` | `0.196 / 0.266` | **PORTED OPT-IN**; discovered rare permanent jumps; S3-robust failed |
| **R6 (CHAMPION)** (Antigravity, §2z-ea, `fdaf0be`) | **ADOPTED `scale_moment="meta"` default:** exact var `(phi, V_xi, sigma_obs)` + lasting-only split (`0.02/wk` Gaussian jumps, capped `dz<=0`); S3 = R4 | **`0.089 / 0.091`** | **`0.306 / 0.304`** | **`0.113 / 0.124`** | **`0.178 / 0.198`** | **ADOPTED CHAMPION** (`S2` beats Model A on FB/Comm/Subm; boundaries `0.993–1.015`) |
| **R7** (Astra 6.2, §2z-ea) | Constrained affine minorant jump budget (`scale_moment="bounded"`, 13 sc S2) | `0.083 / 0.091` | `0.282 / 0.304` | `0.118 / 0.124` | `0.209 / 0.198` | **REJECTED** (Subm `+0.031`, Comm CRPS 0/5, failed planted coexistence) |
| **R8** (Opus 5.5, §2z-ea) | SE-gated `drift_core` in S2 (+2 sc Reddit) + 3-tier `drift_rank_law` (+1 sc S3) | `0.089 / 0.091` | `0.306 / 0.304` | `0.120 /` **`0.087`** | `0.191 / 0.260` | **REJECTED** (best Comm S3 ever, but Subm S3 blew up; exposed **D11**) |
| **R9-A..E** (Antigravity, §2z-eb) | Lag weights (`inv_sqrt_h`, `rel_sqrt_h`, `rel`), D11-fixed `S3_rank`, +1 sc `two_timescale` (`w_fast`, $\phi_f=0.35$) | R9-B: `0.085` / R9-E: `0.090` | R9-B: `0.301` / R9-E: `0.315` | R9-B: `0.107` / R9-E: `0.122` | R9-B: **`0.152`** / R9-E: `0.169` | **ALL 5 REJECTED** (R9-B swept Gate 4/4 but lost `X CRPS 5W/12L`; R9-E lost `3W/14L`) |

### 4.2 Round 6 Champion Exact Goal 1 Scorecard (20 Paired Seeds, Median `[q05, q95]` vs. Empirical)

| Metric | `facebook_a` Emp / **S2** / **S3** | `instagram_hm` Emp / **S2** / **S3** | `reddit_comments` Emp / **S2** / **S3** | `reddit_submissions` Emp / **S2** / **S3** |
|---|---:|---:|---:|---:|
| Top-10 turnover | `0.350` / `0.475` / `0.550` | `0.267` / `0.200` / `0.333` | `0.267` / `0.317` / `0.450` | `0.300` / `0.150` / **`0.300`** |
| `K/4` turnover | `0.237` / `0.218` / `0.223` | `0.295` / `0.221` / `0.259` | `0.162` / `0.124` / `0.147` | `0.162` / `0.146` / `0.177` |
| Weekly rank-1 churn | `0.518` / **`0.482`** / `0.435` | `0.392` / `0.618` / `0.755` | `0.028` / **`0.000`** / `0.200` | `0.057` / **`0.071`** / **`0.066`** |
| Head share (`K/64`, last blk) | `0.229` / **`0.241`** / `0.290` | `0.419` / **`0.405`** / `0.396` | `0.506` / `0.575` / `0.591` | `0.356` / `0.577` / `0.565` |
| Boundary crossing ratio | `0.980` / **`1.015`** / `1.137` | `1.000` / **`0.993`** / `1.157` | `1.009` / **`1.013`** / `1.131` | `1.116` / **`0.996`** / **`1.111`** |
| Weekly departure rate | `0.033` / `0.044` / `0.044` | `0.138` / `0.108` / `0.121` | `0.016` / **`0.015`** / **`0.014`** | `0.012` / `0.017` / `0.021` |
| Imm. crossing% (§2z-ac) | `95.7%` / **`95.3%`** / `94.4%` | `76.2%` / **`74.0%`** / `72.9%` | `98.9%` / `91.6%` / `89.2%` | `99.2%` / **`97.7%`** / **`98.1%`** |
| Gapped $\rho$ (emp 90% CI) | `-0.095 [-.11,-.08]` / `-0.072` / `-0.067` | `-0.021 [-.03,-.01]` / `-0.103` / `-0.081` | `+0.145 [+.14,+.16]` / `-0.047` / **`+0.104`** | `+0.155 [+.14,+.17]` / `-0.041` / **`+0.088`** |
| Asymmetry $D$ (emp 90% CI) | `+0.031 [-.01,+.08]` / `-0.021` / **`+0.044`** | `-0.087 [-.12,-.05]` / `-0.004` / **`+0.082`** | `+0.132 [+.11,+.16]` / `-0.021` / **`+0.149`** | `+0.222 [+.18,+.27]` / `-0.041` / **`+0.163`** |
| 10-decile hook (d1 / d9 / d10) | `+0.16 / -0.07 / -0.25` (S3: `+0.08 / -0.03 / -0.17`) | `+0.12 / +0.01 / +0.01` (S3: `+0.06 / -0.06 / -0.25`) | `-0.22 / +0.11 / +0.05` (**S3:** `-0.19 / +0.14 / -0.03`) | `-0.27 / +0.11 / +0.03` (**S3:** `-0.16 / +0.12 / -0.06`) |

*Out-of-period 2019–20 $\to$ 2021–22 (20 seeds):* `S2` hits boundary (`Comments 1.006 vs 0.947`, `Subm 1.025 vs 0.881`), immediate crossings (`94.2% vs 95.6%`, `98.4% vs 95.0%`), and top-10 turnover (`0.25/0.30` vs `0.30/0.30`). `S3` predicts positive OOP persistence & asymmetry on Submissions (`rho +0.110 vs +0.102`, `D +0.200 vs +0.133`) and positive $D$ on Comments (`+0.054 vs +0.123`). Neither stationary model predicts Reddit's one-time secular head-share drop (`Comments 0.575 -> 0.506`, `Submissions 0.509 -> 0.356`).

### 4.3 Round 6 Champion Exact 17-Cell Goal 2 Scorecard (`M = 39`, Exact `[x_(2), x_(38)]`, Common Cohort)

| Panel | $h$ | `X CRPS` S2 / S3 | `Kal MAE` S2 / S3 (`EWMA` / `no`) | `cov90` S2 / S3 (`0.900`) | `PIT SD` S2 / S3 (`0.289`) | `logR CRPS` S2 / S3 (`rank_bin`) | `fBrier HD` S2 / S3 (`rb`) | `Share HD MAE ppm` (corr) S2 / S3 (`zero` / `EWMA`) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **FB** | 1 | `0.2987 / 0.2994` | `0.4026 / 0.4022` (`0.4078 / 0.4490`) | `0.882 / 0.904` | `0.288 / 0.276` | `0.1968 / 0.1967` (`0.2315`) | `0.0711 / 0.0706` (`0.0847`) | `567 (+0.58) / 578 (+0.57)` (`707 / 610`) |
| | 4 | `0.3419 / 0.3424` | `0.4655 / 0.4659` (`0.4752 / 0.5379`) | `0.891 / 0.906` | `0.282 / 0.275` | `0.2304 / 0.2303` (`0.2707`) | `0.0863 / 0.0880` (`0.1008`) | `648 (+0.63) / 657 (+0.62)` (`859 / 742`) |
| | 13 | `0.4297 / 0.4295` | `0.5800 / 0.5801` (`0.6026 / 0.6724`) | `0.891 / 0.901` | `0.278 / 0.275` | `0.2713 / 0.2714` (`0.3162`) | `0.0978 / 0.0986` (`0.1149`) | `813 (+0.62) / 845 (+0.61)` (`1093 / 969`) |
| | 26 | `0.5119 / 0.5131` | `0.6965 / 0.6949` (`0.7214 / 0.7773`) | `0.890 / 0.897` | `0.279 / 0.278` | `0.3071 / 0.3083` (`0.3425`) | `0.1065 / 0.1054` (`0.1165`) | `897 (+0.55) / 948 (+0.54)` (`1141 / 1044`) |
| **IG** | 1 | `0.4726 / 0.4717` | `0.6373 / 0.6363` (`0.6378 / 0.7903`) | `0.891 / 0.894` | `0.285 / 0.284` | `0.2590 / 0.2589` (`0.3112`) | `0.0835 / 0.0837` (`0.1056`) | `347 (+0.59) / 350 (+0.58)` (`471 / 408`) |
| | 4 | `0.5130 / 0.5121` | `0.6909 / 0.6898` (`0.6940 / 0.8545`) | `0.887 / 0.891` | `0.285 / 0.284` | `0.2765 / 0.2765` (`0.3294`) | `0.0886 / 0.0890` (`0.1105`) | `373 (+0.61) / 367 (+0.63)` (`515 / 446`) |
| | 13 | `0.5907 / 0.5874` | `0.7929 / 0.7923` (`0.8020 / 0.9640`) | `0.888 / 0.888` | `0.286 / 0.284` | `0.2944 / 0.2926` (`0.3469`) | `0.0925 / 0.0919` (`0.1123`) | `422 (+0.61) / 404 (+0.66)` (`585 / 520`) |
| **Comm** | 1 | `0.2080 / 0.2129` | `0.2849 / 0.2854` (`0.2867 / 0.3279`) | `0.903 / 0.934` | `0.281 / 0.261` | `0.0820 / 0.0847` (`0.1234`) | `0.0324 / 0.0338` (`0.0407`) | `166 (+0.48) / 182 (+0.28)` (`180 / 168`) |
| | 4 | `0.2532 / 0.2581` | `0.3455 / 0.3455` (`0.3483 / 0.3944`) | `0.906 / 0.929` | `0.280 / 0.262` | `0.1030 / 0.1054` (`0.1415`) | `0.0422 / 0.0432` (`0.0499`) | `232 (+0.28) / 241 (+0.35)` (`257 / 233`) |
| | 13 | `0.3214 / 0.3243` | `0.4350 / 0.4320` (`0.4395 / 0.4839`) | `0.914 / 0.927` | `0.270 / 0.259` | `0.1310 / 0.1328` (`0.1656`) | `0.0551 / 0.0558` (`0.0626`) | `299 (+0.35) / 312 (+0.31)` (`325 / 314`) |
| | 26 | `0.3935 / 0.3936` | `0.5332 / 0.5276` (`0.5350 / 0.5759`) | `0.911 / 0.923` | `0.271 / 0.262` | `0.1553 / 0.1570` (`0.1871`) | `0.0668 / 0.0677` (`0.0751`) | `331 (+0.55) / 368 (+0.50)` (`374 / 352`) |
| | 52 | `0.5018 / 0.4971` | `0.6816 / 0.6720` (`0.6698 / 0.6991`) | `0.900 / 0.914` | `0.275 / 0.265` | `0.1871 / 0.1891` (`0.2102`) | `0.0769 / 0.0787` (`0.0805`) | `404 (+0.66) / 441 (+0.63)` (`460 / 448`) |
| **Subm** | 1 | `0.1239 / 0.1294` | `0.1657 / 0.1663` (`0.1668 / 0.1839`) | `0.923 / 0.952` | `0.267 / 0.242` | `0.0648 / 0.0685` (`0.1035`) | `0.0219 / 0.0235` (`0.0346`) | `196 (+0.23) / 236 (+0.21)` (`199 / 206`) |
| | 4 | `0.1582 / 0.1617` | `0.2092 / 0.2093` (`0.2103 / 0.2291`) | `0.924 / 0.946` | `0.262 / 0.244` | `0.0848 / 0.0875` (`0.1193`) | `0.0328 / 0.0338` (`0.0426`) | `273 (+0.25) / 306 (+0.37)` (`281 / 268`) |
| | 13 | `0.2177 / 0.2184` | `0.2860 / 0.2854` (`0.2880 / 0.3064`) | `0.934 / 0.941` | `0.252 / 0.246` | `0.1191 / 0.1214` (`0.1459`) | `0.0416 / 0.0436` (`0.0489`) | `474 (-0.03) / 483 (+0.41)` (`476 / 467`) |
| | 26 | `0.2823 / 0.2800` | `0.3755 / 0.3725` (`0.3773 / 0.3929`) | `0.935 / 0.936` | `0.253 / 0.250` | `0.1514 / 0.1540` (`0.1736`) | `0.0535 / 0.0562` (`0.0575`) | `646 (-0.25) / 614 (+0.67)` (`643 / 637`) |
| | 52 | `0.3808 / 0.3784` | `0.5074 / 0.5037` (`0.5072 / 0.5187`) | `0.933 / 0.941` | `0.253 / 0.245` | `0.1962 / 0.2004` (`0.2121`) | `0.0722 / 0.0768` (`0.0752`) | `943 (-0.44) / 838 (+0.81)` (`924 / 924`) |

---

## 5. Verified Empirical Facts (Established by Independent Diagnostics)

Keep these as hard empirical constraints on any proposed mechanism (harmonized with `SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md`):
1. **Universal `s_vol` (`0.69–0.76` log-variance SD, ~1.43× SD spread) & persistent short-run volatility temperament:** Split-half entity volatility Spearman $\rho = 0.62\text{–}0.68$ across 4/4 panels; Poisson count-noise placebo yields `0.000–0.037` (R2A D3). Within fixed permanent-rank tiers, historically volatile vs. quiet thirds differ **`2.85×–3.85×`** in opposite-half weekly variance and correlate `0.24–0.32` with 13–52w forecast-miss size, whereas lasting-variance heterogeneity is weakly identified (`0.58–1.20×`, Astra R4).
2. **Heavy-tailed lasting change (`var / (IQR/1.349)^2 = 1.6×–2.3×` at `h = 52w`):** Pooled `h = 1` ratios (`2.0–4.3`) are inflated by one-off transient spikes and cross-band mixing (within-band Subm is `2.0–3.0`), but the persistent `1.6×–2.3×` excess out to `h = 52w` (vs. `1.11–1.13` in smooth-diffusion simulation) establishes heavy-tailed lasting variance in the body of all 4 ladders (`≈ 0` at FB head, Fable R5 D1). *Identification limit:* `h ≤ 52` does not separate strictly permanent jumps (`S2`) from ~1-year fading surges (`S3`), nor rule out a persistent scale-mixture contribution.
3. **Core-vs-tail calibration tension:** Calibrating lasting, transient, and observation variances strictly to IQR (`Track A`) improves typical-entity fit (`Submissions Gate 0.167`) but leaves simulated weekly departure rates `29%–68%` below empirical (`FB 0.023 vs 0.033`, `Comm 0.006 vs 0.016`, `Subm 0.004 vs 0.012`), whereas matching full mean-square variance restores (or slightly overshoots) turnover (Fable R5).
4. **Weak diversification (`§2z-dc §6`) & production-structure channel split (`Stage 1 P1.4`):** On Reddit, neither item counts ($\gamma_N = 0.065\text{–}0.078$) nor per-item engagement ($\gamma_E = 0.042\text{–}0.120$) diversify like independent parts (`0.50`). Across panels, item count $N$ carries `65–77%` of $\sigma_L^2$ and virtually all persistence on multi-contributor Reddit (`Subm N rho=+0.171` vs. `E +0.027`), whereas per-item reach $E$ carries `63–74%` of $\sigma_L^2$ on single-producer Meta pages (and FB's entire fading-surge third-moment signature `mu21=-0.139, mu12=+0.167, lev=0.885`).
5. **Reddit decline asymmetry, matched-window drift divide, & rank gradient:** Reddit's faller-minus-riser asymmetry $D = +0.132$ `[+0.08, +0.19]` (Comments) and $+0.222$ `[+0.15, +0.28]` (Submissions) is positive at all 6 origins and survives 50-cluster bootstraps and collapse exclusion (`§2z-dx`, `§2z-dq`). On matched-date 86w cuts (`R19`), Reddit retains excess persistence (`+0.06 to +0.15`) whereas Facebook's net drift covariance is negative (`z ≈ -5`, clamped `σ̂_d = 0`). Multi-gap implied drift SDs decay to zero (negative raw covariance clipped) by gap `g = 39w`, ruling out permanent fixed growth rates (R2A D3; `hl_d = 52w` is a model choice). Stratified by permanent rank (`K/16, K/4, K`), Reddit $\sigma_d$ falls sharply toward the head: Comments `0.0064 / 0.0075 / 0.0104`, Submissions `0.0044 / 0.0069 / 0.0103` (2–4× smaller head drift variance than R6 S3 assumes; Opus R8 §1.2).
6. **Empirical surge skew scales steeply with rank:** Bandwise $\kappa_3(\Delta_h X)$ scales `4.3×–13.5×` from head to rank $K$ (`Comments 13.5×, IG 8.0×, Subm 5.5×, FB 4.3×`) — far steeper than `b_xi` (R9 diagnostic).
7. **Decline runs are NOT a Markov decline state:** A sign-preserving within-entity time-permutation null explains `100%` of Reddit's excess decline runs (`Comments r2 1.328 vs null 1.360`, `Subm 1.258 vs 1.299`), and Astra's 3-window mixed 3rd moment is near zero (`+0.0012 / -0.0157`; R2A D2).
8. **Band-pooled transient relaxation is not single-exponential:** Uniform lag weights (`w_h = 1`) overpredict lag-1 variance on 4/4 panels (`Subm +12.8%, Comm +8.5%, FB +5.8%, IG +2.8%`). Adding a fixed fast mode (`φ_f = 0.35`, `+1` sc `w_fast`) flattens lag residuals to `±0.6%` on Reddit/IG (`+1.2%` at `h = 39` on FB), consistent either with multiple shared timescales or a mixture of entities with different single timescales (R9 `diag_two_timescale.py`).
9. **Submissions 52w `cov90` overshoot (`0.923–0.935`) is a location bias, and rank $\ne$ concentration:** Head misses are `1.1%` upper vs. `5.0%` lower (median forecast too high by `-0.016 / -0.050 / -0.109 / -0.193` at `4 / 13 / 26 / 52w` across all 5 origins), tracing to Reddit's 2019–22 secular head compression where re-selected top-78 share fell `50.2% → 34.0%` (newcomers replacing `36%` vs. `~100%` stationary) purely via item volume (`22.4% → 8.7%`) while karma/post rose `2.25× → 3.92×` (Astra R7, Opus R8, `§2z-dj/dk`).
10. **Instagram's opposite-sign asymmetry (`D = -0.087`) is null-relative gain persistence:** Relative to its own homogeneous `S2` null (`p_fall = -0.111, p_rise = -0.107`), empirical Instagram falls revert slightly *less* than expected (`+0.030`) while big **gains** stick strongly (`+0.113` excess) — the mirror opposite of Facebook (where big rises revert *extra*, `-0.075`) and Reddit (where falls persist `+0.221 / +0.305` vs. rises `+0.067 / +0.044`). Meanwhile, bounded far-tail asymmetry on Comments 13w matches R6 S3 (`A(4) 0.0041 vs 0.0042`, `A(6) 0.0019 vs 0.0018`; Opus R8 §1.1).

---

## 6. Dead-End & Negative-Result Registry (DO NOT RE-PROPOSE WITHOUT BREAKING THE FAILURE MECHANISM)

| Rejected Idea (Round) | Exact Quantitative Failure | Root Failure Mechanism |
|---|---|---|
| **`fit_gamma_L = True`** (coupling $v_i$ to lasting shocks $L$, R2) | Worsened `X`/`logR` CRPS at every horizon (+1 sc) | High-$v_i$ entities mostly have noisy short-term bursts, not faster permanent drift |
| **Strict Spec-B equality** (R2) | Collapsed FB $\phi \to 0.45$, 7× worse variogram SSE | Daily replication captures sub-week sampling noise only, not 1-week idiosyncratic bursts; must be lower bound |
| **Decline-state Markov switch / `decline_skew`** (R2A D2) | Sign-preserving permutation explained 100% of runs; 3-window mixed 3rd moment $\approx 0$ | Marginal positive skew + symmetric persistent drift already create apparent decline-run asymmetry |
| **Surge direction/consistency gate** (Astra R4) | Killed Reddit $D$ (`+0.149 -> -0.050`), destroyed 10-decile hook, Subm 52w share corr `+0.81 -> +0.46` | Gate was too aggressive, zeroing genuine surges on all 4 full panels |
| **Robust IQR core without jumps (`Track A`)** (Fable R5) | Subm Gate `0.167`, but halved departure rates everywhere (`FB 0.023 vs 0.033`, `Comm 0.006 vs 0.016`) and hurt Comm Gate (`0.177`) | Rank turnover/crossings are collective statistics driven by neighbors' rare jumps |
| **Per-panel $\lambda_J$ profiling on all-$h$ IQR** (Fable R5, 5 variants) | Swung to grid edges, fired on jump-free plants, eroded core $\sigma_L \to 0$ | `lambda_J * h` curvature on `h=14..52` is confounded by drift $h^2$ and finite-sample band noise |
| **Re-pooling $\kappa_5$ to shrink surge $\mu_s$** (Fable R5 D4) | Lowered $\mu_s$ by only `6–26%`; top `0.5%` still carried `79–91%` of $\kappa_5$ | 5th cumulant is inherently dominated by the extreme `0.5%` tail |
| **Full robust IQR scaling (`scale_moment="robust"`) inside `S3` or as default** (R5–R6) | Broke `S3` (`Subm Gate 0.266`, Comm OOP imm. cross `0.70`); under-dispersed FB/IG `cov90` (`0.865–0.876`) | Shrinking $(V_\xi, \sigma_{\text{obs}})$ to IQR under-covers short-lag FB/IG; Laplace `0.01/wk` jumps blow up FB head/buffer |
| **Unclipped jump slope $b_J$ or `0.01/wk` Laplace jumps in `meta`** (R6) | Subm `T0=53` blew up (`1.259`); FB `boundary 1.295`, `dep_rate 0.068` | Unbounded positive slope extrapolates exponentially into `K..4K` buffer |
| **`trim10` volatility filter statistic** (R6) | Hurt IG, Comments, and Submissions S3 vs. Astra's `median` | Extreme weekly bursts leak into 10%-trimmed means |
| **Constrained affine minorant jump budget (`scale_moment="bounded"`, 13 sc)** (Astra R7) | Regressed Subm S2 (`0.178 -> 0.209`), Comm S2 (`0.113 -> 0.118`), Comm CRPS 0/5, 10/12 non-FB spans; failed planted head-jump (`0/3`) & coexistence (`0/3`) | Simultaneous inequality constraints on 7 noisy band gaps let one noisy small band crush neighboring bands; subtracting surges exhausts jump budget |
| **SE-gated `drift_core` in `S2` (+2 sc) + 3-tier `drift_rank_law` in `S3` (+1 sc)** (Opus R8) | Comm S3′ hit `0.087`, but S2′ regressed Reddit Gates (`0.120 / 0.191`) & `logR CRPS` (9/10), and Subm S3′ blew up (`0.198 -> 0.260`, `T0=80: 0.427`) | Exposed **D11**: bandwise subtraction of surges + drift leaves 5–6/7 Reddit bands at exact `0` lasting variance, causing bound-to-bound $\beta$ swings; symmetric drift in S2 worsens $D$ (`-0.054/-0.081`) |
| **Variogram lag reweighting (`inv_sqrt_h`, `rel_sqrt_h`, `rel`)** (R9-A/B/D) | `R9-B` swept Gate v1 4/4 (`0.085/0.301/0.107/0.152`), **but** lost Goal 2 `X CRPS 5W/12L` (`Subm 52w +0.0187, cov90 0.950`); `R9-D` lost `2W/15L` | Heavy lag-1 weighting collapses $\phi \to 0.35\text{–}0.55$ on short/medium training windows, inflating lag-52 variance by `+4–6%` |
| **Rank-scaled S3 (`b_surge + b_d` + `inv_sqrt_h`)** (R9-C) | Solved D11 (`0/7` zero bands on all 10 Reddit windows) & halved Subm S3 SD (`0.118 -> 0.058`), but still trailed R6 S3 on 3/4 Gates (`0.105/0.328/0.113/0.211`) | `inv_sqrt_h` degraded FB/IG/Subm passing/lasting split even after fixing D11 |
| **Explicit two-timescale passing (`w_fast` at $\phi_f=0.35$, `rel`, 3/5-state Kalman, +1 sc)** (R9-E) | Fit every lag `h=1..52` to `<0.6%` and nailed exact FB/Comm `Turn10` (`0.350/0.267`), **but** lost `14/17` S2 `X CRPS` & `kalMAE` cells and failed Gate on IG/Comm | Better 2nd-moment variogram fit did NOT translate to better linear-Kalman `X CRPS` (see Open Challenge #2 & #3) |

---

## 7. Anatomy of the Remaining Open Challenges (The "Crack-Open" Frontier)

These are the exact structural walls where genuinely new ideas could break past the Round 6 Pareto frontier:

### Challenge 1: The `S2`–`S3` Unification & D11 Collinearity Wall
- **Symptom:** We still carry two separate arms (`S2` 12 sc vs. `S3` 14–15 sc). `S2` is dramatically cleaner on `Gate v1` (`0.113/0.178` on Reddit), boundary ratios (`0.993–1.015`), and short/medium `X`/`logR` CRPS, **but** misses Reddit persistence ($\rho = -0.04$ vs. `+0.15`), asymmetry ($D = -0.04$ vs. `+0.13/+0.22`), and gets **negative** 26–52w head share-shift correlation on Submissions (`-0.25 / -0.44` vs. `S3`'s `+0.67 / +0.81`). Conversely, `S3` captures $\rho, D$, the 10-decile hook, and `r = +0.81`, **but** overshoots top-10 turnover and boundary ratios (`1.13–1.16`), and suffers from **Opus D11** (bandwise subtraction of surges + drift leaves 5–6/7 inside-$K$ bands at exact `0` lasting variance, causing violent bound-to-bound $\beta$ swings).
- **Unbuilt hypothesis (Opus R8 §6.3) & beyond:** Fit the **component rank laws jointly** across the entire `(band b × lag h)` variogram surface (`sigma_L0, beta, a_xi, b_xi, a_obs, b_obs` directly in low-dimensional smooth space rather than 7 unconstrained bandwise NNLS fits followed by log-WLS on surviving positive bands), coupled with rank-scaled surges (`b_surge` from bandwise $\kappa_3$) and SE-gated rank-scaled drift (`b_d`). **Deeper question:** Why did `S2`'s 52w head share-shift correlation on Submissions flip all the way to **`-0.44`** (even worse than `EWMA +0.08`) while `S3` hit **`+0.81`**? Is that purely the missing drift state $d_i$ in the Kalman filter, or is `S2`'s passing $\xi$ over-reverting genuinely trending head subreddits?

### Challenge 2: Non-Gaussian / Jump-Aware Filtering & Endpoint Heterogeneity (0 Generative Scalars!)
- **Symptom:** The Round 6 simulator generates **rare permanent Gaussian jumps** (`S2`) and **one-sided exponential surges** (`S3`), yet `filter_endpoints` still runs a **linear Gaussian Kalman filter** (which smears jump variance $\lambda_J \sigma_J^2$ uniformly into every weekly step $q_L$, and treats asymmetric positive surges as symmetric Gaussian AR(1) innovations). Meanwhile, Opus R8 D3–D4 showed that `_volatility_posterior` shrinks calm top-100 entities upward toward a rank-blind population prior, leaving in-sample top-100 median $|\Delta X_1|$ `12–18%` too large (`+5–11%` from the prior shrinkage alone).
- **Why this is fertile ground:** Improving the **inference/filtering algorithm** for the *exact same* generative equations adds **zero generative parameters** (Goal 3 free!), leaves Goal 1 bit-identical (cannot break boundaries/turnover), and directly attacks Goal 2 `X CRPS`, `logR CRPS`, `cov90`, `shareHD`, and `Gate v1`!
- **Candidate directions to explore:**
  - *Exact/approximate jump-detecting (IMM / 2-component Gaussian mixture or Huberized-gain) Kalman filter* for `S2` (recognizing when a large innovation $|\nu_t| \gg \sigma_{\text{typical}}$ is a permanent level jump vs. a passing spike, instead of smearing `jump_var` into every quiet week's Kalman gain!).
  - *Asymmetric / non-negative surge-aware filter* for `S3` (a positive jump innovation updates $s_{it} \ge 0$, whereas a sharp drop cannot be a negative surge and must update $L_{it}$ or $d_{it}$!).
  - *Rank-conditioned or L1/Huber volatility posterior* (Fable D3 noted plain `mean(|ΔX_1|)` beat `median(|ΔX_1|)` on planted intermittent panels like Instagram; Opus D4 noted rank-dependent volatility dispersion).
  - *Why did `R9-E` (`two_timescale`) lose 14/17 `X CRPS` cells despite fitting every lag `h = 1..52` to `<0.6%`?* Diagnosing whether `rel` lag-weighting shifted `qL` or whether the linear Kalman filter mis-weighted the fast vs. slow state could turn that diagnostic discovery into a real win.

### Challenge 3: Identifying Rare-Jump Rate & Rank Profile Without Fragile Bandwise Constraints
- **Symptom:** In Round 6, `JUMP_LAM_FIXED = 0.02/wk` is a cross-platform convention and jump rank scaling inherits `b_xi`, which puts `0.00295/wk` jump variance onto Facebook's jump-free head (`0.00014` empirical) and under-allocates `0.00051/wk` to Submissions' head (`0.00248` empirical). Yet both per-panel $\lambda_J$ profiling (Fable R5) and constrained affine minorant fitting (Astra R7) failed.
- **Open question:** Is there a **low-variance, bounded-influence moment** (e.g., empirical characteristic function $\log|\hat{\varphi}_h(\omega)|$, log-Laplace / quantile-slope scaling across `h = 1, 4, 13, 26`, Huber/Tukey biweight scale vs. variance, or rank-crossing tail excursion rate) that cleanly identifies jump rate $\lambda_J$ and/or jump rank slope $b_J$ without collapsing on short panels (`T = 52`) or conflicting with fading surges? Or is a **single unified compound-Poisson / Lévy-jump law** (where upward jumps partially decay and downward jumps persist) cleaner than separate symmetric jumps + asymmetric surges?

### Challenge 4: Explaining Instagram's Opposite-Sign Asymmetry ($D = -0.087$) & Reddit's Residual Leverage (`1.11–1.13` vs `0.89`)
- **Symptom:** `S3` only allows **positive** fading surges ($\mu_s > 0$), which gets the right sign on Reddit (`D = +0.132 / +0.222`) and Facebook (`D = +0.031`), but gets the **exact wrong sign** on Instagram (`S3 D = +0.082` vs. empirical `-0.087 [-0.122, -0.050]`). Read against its own homogeneous `S2` null (`p_fall = -0.111, p_rise = -0.107`), empirical Instagram falls revert slightly *less* than expected (`+0.030`) while **big gains stick strongly (`+0.113` excess)**—the mirror opposite of Facebook (where gains revert *extra*, `-0.075`) and Reddit (where falls persist much more strongly than gains). Meanwhile, on Reddit, empirical volatility leverage is `1.11–1.13` (fallers become *more* volatile) whereas `S3` gives `0.87–0.89` (because positive surges raise volatility after gains, opposite of leverage).
- **Open question:** What single minimal, theoretically interpretable mechanism (e.g., signed/two-sided fading excursions, asymmetric jump persistence, or state-dependent volatility / censoring-floor coupling) explains Reddit's leverage `> 1` and/or accounts for Instagram's null-relative gain persistence without violating the R2A D2 permutation-null result?

### Challenge 5: Head Share, Submissions Top-10 Turnover (`0.150` vs `0.300`), & Secular Drift Diagnostics
- **Symptom:** On `reddit_submissions_long`, `S2` under-predicts top-10 turnover (`0.150` vs. `0.300`) and both `S2`/`S3` stay near `0.57` head share while empirical head share fell `0.511 -> 0.356`. In rolling Goal 2 forecasts, Submissions shows a systematic head median location bias (`-0.016 / -0.050 / -0.109 / -0.193` at `4/13/26/52w`).
- **Open question:** Should secular ladder shape drift remain **outside** the stationary stochastic model (treated as an exogenous regime shock that a stationary model *should* flag rather than extrapolate — Opus R8's view), or is part of Submissions' head-share flattening actually an endogenous dynamical effect (e.g., head-specific size-volatility slope $\beta$, rank-dependent drift $b_d$, or non-linear Atlas drift $g(z)$ at the top of the ladder)? Note that Opus R8 `S2′` dropped Submissions' final head share from `0.577` to `0.436` *purely from stationary rank-dependent persistent drift* — why did stationary drift flatten the head share so dramatically, and can that insight be harnessed without losing Gate v1?

### Challenge 6: Cross-Platform Micro-Foundation & Held-Out Generalization Prep
- **Symptom:** The Stage 1 P1.4 inversion (supply $N$ dominates Reddit; engagement-per-item $E$ dominates FB/IG) is our sharpest substantive explanation of *why* platforms split on $\sigma_{\text{obs}}$ and $\sigma_d$, yet the generative model currently models only scalar $X = N + E$.
- **Open question:** Before opening the sealed datasets (`Reddit 2023–24 bridge`, `Wikipedia` pageviews, `YouTube`), should we (a) crack one or two of Challenges 1–5 to improve the scalar meta-model first, (b) keep the scalar meta-model at Round 6 (`fdaf0be`) and design a killer pre-registered held-out test that decisively distinguishes mechanisms on unseen platforms, or (c) test whether an optional 2-channel $(N, E)$ diagnostic/extension improves forecasts where item counts are observed?

### Challenge 7: The "+2 to +3 Theoretically Motivated Parameters" Question (Conceptual Simplicity Over Scalar Counting)
- **Context:** Rounds 1–9 leaned heavily on minimizing the exact count of estimated scalars (`11` vs `12` vs `14` vs `15`). While lower parameter count is better *all else equal*, a *PNAS*-track paper is judged on **conceptual clarity, theoretical coherence, identifiability, and scientific testability**—not on whether the core model has 12 scalars versus 15. Worse, hyper-optimizing scalar count can force awkward, unidentifiable fixed conventions (`λ_J = 0.02/wk`, `hl_d = 52w`, inheriting `b_xi` for jumps, forcing `S2` and `S3` into separate incompatible arms) that actually *hurt* conceptual simplicity.
- **Explicit provocation for the Council (as one strand of the broader discussion):** Suppose you were granted **2 or 3 additional theoretically motivated parameters** (or allowed to replace current ad-hoc conventions with cleaner, interpretable parameters). Are there specific ways those parameters would **not only improve predictions**, but also:
  1. **Yield a more theoretically coherent unified equation** (e.g., dissolving the `S2`–`S3` split into one legible stochastic law whose special cases nest random growth, heavy-tailed shocks, fading surges, and persistent drift)?
  2. **Directly formalize and test hypotheses experts care about** (e.g., testing single-producer reach $E$ vs. multi-contributor volume $N$; testing whether heavy-tailed shocks differ by rank or sign; testing permanent vs. fading shocks; testing persistent volatility temperament in lasting vs. transient channels; or cleanly distinguishing endogenous rank-dependent drift from exogenous secular shifts)?
  3. **Make the framework genuinely reusable** by other social/computational scientists studying new platforms (YouTube, Wikipedia, TikTok, podcasts, news outlets)?

---

## 8. Protocol for Incoming AI Models (Brainstorming & Research Council)

### Phase A: Independent Generative Brainstorming (Before Seeing Other Models' Ideas)
When generating ideas from this packet, think both **strategically** (what makes this a landmark *PNAS*-level model and paper?) and **technically** (exact equations, identification, diagnostics). Structure each concrete proposal with the following schema so the subsequent AI Council can compare, cross-examine, evolve, and prioritize them cleanly:
1. **Target Challenge(s) & Publication Payoff:** Which tension(s) from Section 7 does this attack, and how does it advance *both* predictive power AND conceptual clarity / theory testing for the paper?
2. **Core Mathematical Idea:** Exact equations (generative process, estimator, or filter). Explicitly distinguish **generative changes** (affecting Goals 1–4), **inference/filter changes** (affecting Goal 2 & Gate v1 at 0 generative scalars), and **estimation changes** (affecting finite-sample stability/identification).
3. **Conceptual Simplicity & Identification Accounting:** Delta in free scalars (`+0`, `+1`, `+2`, `+3`) *and* net change in conceptual complexity (e.g., does adding 2 identifiable parameters *remove* 3 awkward ad-hoc conventions or eliminate the `S2`/`S3` fork?). State the exact declared moment that identifies each parameter and how it zeros out where absent.
4. **Anti-Duplication Check Against Section 6:** Explicitly state which dead end(s) in Section 6 this resembles and *mathematically why* it avoids that exact failure mechanism.
5. **Falsifiable Pre-Run Predictions & Hypothesis Tests:** Quantitative expected gains AND honest risk/trade-off predictions across `Gate v1`, `Goal 1`, `Goal 2`, planted synthetic recovery, and what substantive hypothesis it enables us to test cleanly on DEVELOPMENT and untouched held-out platforms.
6. **Minimal Cheapest Diagnostic First:** A 1-script diagnostic on the 4 DEVELOPMENT caches that can falsify the idea in `< 2 minutes` before running the full Gate + Gold harness.

### Phase B: Research Council Deliberation Criteria
When the council convenes to cross-examine and prioritize brainstorms:
- **Judge by scientific & conceptual leverage, not scalar-count fetishism:** Evaluate every candidate jointly on (i) predictive Pareto improvement (`Gate v1` + `Goal 1` + `Goal 2`), (ii) **conceptual simplicity & theoretical coherence** (replacing messy conventions/forks with clean, expert-legible mechanisms), and (iii) **hypothesis-testing power** on both DEVELOPMENT and untouched platforms. Both `+0`-scalar estimator/filter breakthroughs and `+2–3`-parameter theoretical unifications deserve serious, fair-minded evaluation.
- **Enforce Pareto discipline & anti-sycophancy:** An improvement on `Gate v1` that loses on `Goal 2 X CRPS` (`R9-B` failure mode) or breaks `Goal 1` boundaries/turnover (`Track A` failure mode) is NOT a win. Preserve genuine disagreements rather than smoothing them into bland consensus—turn disagreements into concrete, discriminating empirical tests!
- **Know when to stop developing and unseal:** Explicitly assess which improvements have high expected scientific and predictive return *before* freezing the held-out protocol versus which questions are better answered directly by freezing a clean protocol and unsealing Reddit 2023–24, YouTube, and Wikipedia.

---

## 9. Quick-Reference Repository Map for Agents

| File / Directory | Purpose |
|---|---|
| `AGENTS.md` | Mandatory session rules, sealed-data guard, adoption gate rules |
| `llm_fitting/SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md` | **Companion dossier:** 5 vetted stylized facts, evidence nuggets, figures, and claim boundaries |
| `llm_fitting/common_rankdiff.py` | **Round 6 Champion** (commit `fdaf0be`, 1,985 lines) |
| `tests/test_common_rankdiff.py` | 23 unit, ADEMP recovery, alignment, and bit-identity tests |
| `llm_fitting/MODEL_STATUS.md` (§2z-dx–§2z-eb, lines 14320–14556) | Canonical append-only record of Rounds 1–9 |
| `llm_fitting/GATE_LEDGER.md` | Every exact frozen Gate v1 evaluation across the program |
| `llm_fitting/EXPOSURE_LEDGER.md` & `llm_fitting/SEALED_PATHS.json` | Dataset exposure status & sealed-folder boundaries |
| `llm_fitting/runs/2026-11-25_common_model/benchmark_candidate.py` | Exact apples-to-apples Gate v1 + Gold Benchmark runner |
| `llm_fitting/runs/2026-11-25_common_model/REPORT.md` | Full Rounds 1–9 development report (§§1–14) |
| `llm_fitting/runs/2026-11-25_common_model/{astra_v2,fable_v2,round6_meta,astra_v3,opus_r8,round9_unified}/` | Isolated code, diagnostics, logs, and reports from Rounds 4–9 |
