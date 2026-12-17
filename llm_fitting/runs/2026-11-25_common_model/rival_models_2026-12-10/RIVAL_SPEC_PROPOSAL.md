# Pre-Implementation Review: Fair Multi-Platform Rival-Model Benchmark Suite

**Goal:** Extend our rival-model evaluation beyond October 2026's Reddit-Submissions-only null worlds (`paper/pnas_si.tex` §"Model atlas") to **all three clean DEVELOPMENT panels**:
1. **Facebook Pages** (`facebook_a`, $T=86$, $K=3,500$, $N=14,000$)
2. **Reddit Comments** (`reddit_comments_ext`, $T=213$, $K=12,500$, $N=50,000$)
3. **Reddit Submissions** (`reddit_submissions_long`, $T=212$, $K=5,000$, $N=20,000$)

*(Instagram is explicitly excluded by the owner because query censoring makes it a much less clean rival test. Strictly DEVELOPMENT caches only; ZERO contact with SEALED or EXPOSURE-UNKNOWN paths.)*

## Why We Are Doing This Now
In the October 2026 null-world atlas (`llm_fitting/runs/2026-10-18_pnas_push/null_worlds.py` and `null_worlds_r7.py`), classic literature models (`gibrat`, `atlas`/firm-like, `neutral` copying, random rank jumps) were:
1. Run **only on Reddit Submissions** (not Facebook Pages or Reddit Comments);
2. Partially **hardcoded** (`sigma = 0.10`, `Zipf slope = 1.0`, `M = 1.5e6, mu = 0.003`) rather than fairly calibrated to each platform's own training moments;
3. Evaluated only on Goal 1 macro statistics, never under the unified **November 2026 Goal 1 (20 paired seeds) + Goal 2 (5 strictly prefix-trained rolling origins × $M=39$, stratified by permanent rank & volatility tercile)** harness right alongside our **9-scalar model (`P4_m3_9sc`)** and **12-scalar Round 6 parent (`M0_R6`)**.

## Proposed Lean, Fair Rival Lineup (6 Canonical Families)

Every rival model below is calibrated strictly from each platform's training data (zero score tuning, zero platform-name switches) and evaluated by the **exact same Goal 1 and Goal 2 scoring code** (`round3_gold_benchmark.py` + `parsimony_ablation_g2.py`) as `P4_m3_9sc` and `M0_R6`:

1. **`R1a_gibrat_1w` & `R1b_gibrat_long` — Pure Proportional Random Walk (Gibrat 1931; Huberman & Adamic 1999 base)**
   - **Equation:** $X_{i,t+1} = X_{it} + \sigma_{\text{rw}} \eta_{it}$, $\eta_{it} \sim \mathcal{N}(0, 1)$, zero drift, no passing/lasting split, no volatility heterogeneity, no absence.
   - **Fair calibration (two horizons so neither is a strawman):**
     - `R1a_gibrat_1w`: $\sigma_{\text{rw}}$ estimated from pooled top-$K$ 1-week centered increment SD ($\sqrt{\widehat{\mathrm{Var}}(\Delta_1 \tilde{X})}$).
     - `R1b_gibrat_long`: $\sigma_{\text{rw}}$ estimated from pooled top-$K$ long-horizon variance growth ($\sqrt{\widehat{\mathrm{Var}}(\Delta_{26} \tilde{X})/26}$, or $h=13$ if short).
   - **Goal 1 start:** Observed starting ladder `L0` (same starting levels as our model—not an arbitrary Zipf curve).
   - **Goal 2 forecast:** $X_{i,T_0+h} = X_{i,T_0} + \sum_{s=1}^h \sigma_{\text{rw}} \eta_{i,s}$ (exact ensemble rollout across $M=39$ paths, re-ranked at each $h$).

2. **`R2_ar1_fixedhome` — Stationary Entity-Mean-Reverting AR(1) / Ornstein–Uhlenbeck**
   - **Literature role:** The canonical stationary time-series rival (100% transitory fluctuations around fixed entity equilibria, zero lasting diffusion—the exact opposite pole from Gibrat).
   - **Equation:** $X_{i,t+1} - \mu_i = \rho (X_{it} - \mu_i) + \sigma_e \eta_{it}$.
   - **Fair calibration:** Pooled within-entity lag-1 autocorrelation $\hat{\rho} = \mathrm{Corr}(X_{it}-\bar{X}_i, X_{i,t-1}-\bar{X}_i)$ (or bias-corrected Kendall/within-entity variogram ratio) and innovation SD $\hat{\sigma}_e = \sqrt{\widehat{\mathrm{Var}}_{\text{within}}(X) \cdot (1-\hat{\rho}^2)}$. In Goal 2, $\hat{\mu}_i$ is each entity's empirical-Bayes shrunk training mean (shrunk toward its permanent-rank band mean using $\hat{\sigma}_e^2 / (1-\hat{\rho}^2)$ vs. between-entity variance) so entities with short histories don't overfit!
   - **Goal 1 start:** $\mu_i$ set to observed first-block ladder `L0`, initial deviation drawn from stationary $\mathcal{N}(0, \sigma_e^2/(1-\rho^2))$.

3. **`R3_firm_gabaix` — Platform-Calibrated Firm-Like Random Growth with Size Protection & Reflecting Floor (Stanley et al. 1996; Gabaix 1999, 2009)**
   - **Equation:** Lasting level evolves with firm-benchmark size-volatility exponent $\beta_{\text{firm}} = 0.20$:
     $$L_{i,t+1} = \max\Big(L_{it} - \bar{g} + \sigma_{L0} e^{-0.20\,\mathrm{clip}(L_{it}-L_K, u_{\text{lo}}, u_{\text{hi}})} \eta^L_{it},\; L_{\text{floor}}\Big)$$
     plus the platform's own calibrated rank-homogeneous passing/observation layer ($\phi, \bar{V}_\xi, \bar{\sigma}_{\text{obs}}$, $s_{\text{vol}}=0$, no jumps, no absence) so it is NOT unfairly penalized for lacking short-run noise!
   - **Fair calibration:** $\sigma_{L0}$ refitted by octave-weighted WLS at fixed $\beta = 0.20$ to match each panel's measured lasting variance; common negative drift $\bar{g} = \sigma_{L0}^2 / (2 S_K)$ from Gabaix's exact stationary Zipf formula (where $S_K$ is the panel's observed ladder slope around $K$), with reflecting floor $L_{\text{floor}}$ at the bottom of the observed buffer `min(L0)`.
   - **Goal 1 start:** Observed deconvolved starting ladder `L0` (plus optional check against Zipf start? We prefer keeping it lean on the observed ladder so every rival gets the exact same realistic starting spacing!).
   - **Goal 2 forecast:** Exact 2-state Kalman filter + ensemble rollout using its own $(\sigma_{L0}, \beta=0.20, \bar{g}, \phi, \bar{V}_\xi, \bar{\sigma}_{\text{obs}})$.

4. **`R4_atlas_brownian` — Classical 1-State Smooth Brownian Atlas Model (Fernholz 2002; Banner, Fernholz & Karatzas 2005)**
   - **Equation:** Pure continuous level diffusion held stationary by closed-form Atlas rank drift $g(r)$:
     $$X_{i,t+1} = X_{it} + g(r_{it}) + \sigma_L \eta_{it}, \qquad \eta_{it} \sim \mathcal{N}(0, 1)$$
     No passing/observation split, no rare jumps, no individual volatility temperament $s_{\text{vol}}$, no absence.
   - **Fair calibration:** $\sigma_L$ = panel's constant lasting diffusive SD (octave-weighted WLS of total lasting variance $s_{L,\text{var}}^2$ at $\beta=0$); $g(r)$ = exact closed-form Atlas drift `_closed_form_atlas_drift` holding `ladder_obs`.
   - **Goal 2 forecast:** Direct 1-state ensemble rollout from observed $X_{i,T_0-1}$ under $X_{i,t+1} = X_{it} + g(r_{it}) + \sigma_L \eta_{it}$.

5. **`R5_neutral_copying` — Platform-Calibrated Neutral Copying / Wright–Fisher Model (Bentley et al. 2007; Evans & Giometto 2011; Acerbi & Bentley 2014)**
   - **Equation:** Each week, total discrete items $M$ are drawn proportionally to last week's counts $(1-\mu) p_{it}$, plus $\mathrm{Poisson}(M\mu)$ new entrants with count 1 (or entry pool), mapped to log activity $X_{it} = \log(1 + C_{it})$.
   - **CRITICAL FAIRNESS QUESTION FOR REVIEWERS:** How should $(M, \mu)$ be calibrated fairly on Facebook Pages, Reddit Comments, and Reddit Submissions?
     - If $M$ is raw total weekly interactions (e.g. $10^8$ on Facebook), multinomial noise $\sqrt{p(1-p)/M}$ is tiny ($\sim 10^{-4}$), making top accounts virtually frozen! Conversely, in cultural-evolution / Wright–Fisher applications, $M$ is the **effective sample size** (often calibrated to total weekly activity or matched to observed turnover / effective item count), and $\mu$ is the weekly innovation / newcomer share!
     - Our proposed fair calibration: set $M$ to each panel's **actual median weekly total top-$K$ activity** (capped at $2\times 10^6$ only if needed for memory/runtime? Wait—NumPy multinomial handles $M = 10^8$ in exact $O(N)$ time with zero extra memory!) AND set $\mu$ to match each panel's **observed weekly entry/turnover rate** (specifically the fraction of weekly top-$K$ activity held by newly entering entities, or matched to observed top-$K$ weekly boundary exit rate)—starting from each panel's actual observed starting count distribution `expm1(L0)` (not an arbitrary burn-in)!
     - Please advise if there is a cleaner, even fairer textbook calibration of $(M, \mu)$ (e.g., testing effective $M_{\text{eff}}$ calibrated to match observed median weekly variance vs. raw total activity $M$)!

6. **`R6_iniguez_rankflux` — Platform-Calibrated Rank-Space Displacement & Replacement Model (Iñiguez, Pineda, Gershenson & Barabási 2022, *Nature Communications*)**
   - **Equation:** Exact discrete rank-space dynamics on ranks $1 \dots N$ (open list of size $K$ inside pool $N = 4K$):
     - Each step, with per-element weekly displacement rate / local rank diffusion (or Iñiguez's exact continuous-time / weekly Poisson Lévy-vs-local displacement + replacement flux $\nu$): elements either undergo local rank diffusion (or random rank jump to a new rank) or exit the top-$K$ and are replaced by newcomers from the pool.
     - **CRITICAL FAIRNESS QUESTION FOR REVIEWERS:** In Iñiguez et al. (2022), the exact two-parameter model has: (i) **displacement** where an element at rank $R$ jumps to a random rank uniformly in $[1, N]$ at rate $\tau$ (or diffuses locally via adjacent swaps at rate $D$), and (ii) **replacement** where an element exits the system and is replaced at rate $\nu$ (giving open-vs-closed flux parameter $p = \nu / (\tau + \nu)$). We want to implement Iñiguez et al.'s **authentic** model (calibrated directly to each panel's observed weekly flux/departure rate and observed rank-change profile $C(R)$), and map ranks to levels via the fixed observed ladder `ladder_obs[r-1]` ONLY for level-dependent checks (boundary crossing ratio, `X CRPS`) while scoring its primary native outputs on **rank metrics** (turnover at top-10, $K/64$, $K/16$, $K/4$, $K/2$; $C(1)$, $C(10)$; `logR CRPS`; `fair head Brier`).
     - Please confirm the cleanest faithful weekly discretization of Iñiguez et al. (2022) so we neither over-complicate it nor misrepresent it!

7. **Reference Arms (Exact Same Harness & Seeds/Origins):**
   - **`P4_m3_9sc`** (9-scalar core), **`C2_9sc_pure_param`** (9-scalar pure closed-form SDE), **`M0_R6`** (12-scalar Round 6 parent), plus Goal 2 heuristics (`EWMA`, `rank_bin`, `no_change`).

## Specific Questions for Your Independent Review
Keep your review **concise, practical, and strictly focused on fairness and validity** (no scope bloat!):
1. **Fairness audit of `R1`–`R6`:** Is every rival model properly specified and fairly calibrated so that its failures on Facebook Pages, Reddit Comments, and Reddit Submissions will be **genuinely characteristic of that model family** (and not a strawman calibration bug)? Flag any specific unfairness and give the simplest concrete fix.
2. **Calibration of `R5` (Neutral Copying) and `R6` (Iñiguez Rank-Flux):** What is the cleanest, most faithful, referee-proof calibration of $(M, \mu)$ for Wright–Fisher neutral copying and $(\tau, \nu)$ / diffusion for Iñiguez et al. (2022) across our three panels?
3. **Missing classic rival?** Is there any single obvious classic rival missing that a PNAS referee would immediately demand (max 1 suggestion, only if genuinely essential)?
4. **Scoring comparability:** Confirm any subtle traps in scoring `R1`–`R6` on Goal 1 (20 paired seeds) and Goal 2 (5 prefix-trained origins × $M=39$, stratified by permanent rank & volatility tercile) across FB, RC, and RS.
