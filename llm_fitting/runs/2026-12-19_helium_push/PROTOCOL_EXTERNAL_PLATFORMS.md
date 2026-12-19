# Pre-Registered External Validation Protocol: Stack Overflow Tags & GitHub Repositories

**Status:** FROZEN BEFORE ANY VALUE-LEVEL DATA CONTACT  
**Date:** 2026-12-19  
**Author:** Gemini Helium (Independent Scientific Push, `llm_fitting/runs/2026-12-19_helium_push/`)  
**Sealed-Data Guarantee:** Zero contact with any dataset listed in `llm_fitting/SEALED_PATHS.json` (Reddit 2023–24 bridge, Wikipedia pageviews) or YouTube. Both platforms below are brand-new, publicly served via ClickHouse Playground (`sql-clickhouse.clickhouse.com`, anonymous `demo` user).

---

## 1. Platform Definitions, Windows & Universe Rules

All dates are Monday-anchored UTC calendar weeks (`toMonday(dt)`). Universe membership for full-panel stylized facts uses absence-penalized permanent rank over the full window (matching `minimal_rankdiff.py` with buffer `4 * K`); rolling-origin forecast evaluations use **strictly prefix-trained** universes, permanent ranks, centering medians, and parameters from `[:T0]` only (zero lookahead).

### Platform A: Stack Overflow Tags (`stackoverflow.posts`)
- **Ecosystem type:** Multi-contributor community Q&A (structural analog to Reddit communities, but on a completely different platform with **true total views**).
- **Window:** `2018-12-03` to `2022-12-25` (**212 complete weeks**, matching Reddit's exact pre-ChatGPT calendar window).
- **Unit (`entity_id`):** Individual Stack Overflow tag extracted from `Tags` (`<tag1><tag2>...`, lowercased; **all tags** of each question counted).
- **Filter:** `PostTypeId = 'Question'`.
- **Primary activity metric:** `metric_value = sum(ViewCount)` (strictly non-negative, 7.57B total views across 6.63M questions in window).
- **Co-tracked columns:** `item_count = count()` (questions/week, $N$), `per_item = ViewCount / N` ($E$), `total_answers = sum(AnswerCount)`.
- **Primary rank cutoff:** `K = 2,500` (buffer `4 * K = 10,000`).
- **Caveat declared upfront:** `ViewCount` in the Stack Overflow dump is cumulative as of the dump snapshot (`2024-03-31`), so questions posted near the end of 2022 had slightly less time (~15 months) to accrue views than 2019 questions (~4–5 years). This produces a gentle platform-wide secular downward drift in late-2022 `ViewCount` (removed by weekly top-$K$ median centering in all movement/forecast metrics), while `item_count` ($N$, questions posted that week) and `AnswerCount` (answers posted) have zero snapshot truncation bias. Therefore we **also** run the core non-parametric diagnostics on `item_count` ($N$) as a truncation-free sensitivity check.

### Platform B: GitHub Repositories (`github.repo_events_per_day`)
- **Ecosystem type:** Single-project open-source repositories (structural analog to creator/page ecosystems).
- **Window:** `2019-01-07` to `2022-12-25` (**208 complete weeks**, aligned with Reddit & Stack Overflow).
- **Unit (`entity_id`):** `repo_name`.
- **Primary metric (`github_stars`):** `WatchEvent` weekly count (human developer stars; zero CI commit noise). Cutoff: `K = 2,000` (buffer `4 * K = 8,000`).
- **Secondary metric (`github_activity`):** `WatchEvent + ForkEvent + IssuesEvent + IssueCommentEvent` weekly count (broader human interaction, excluding automated `PushEvent`/`CreateEvent`/`DeleteEvent`). Cutoff: `K = 3,500` (buffer `4 * K = 14,000`).

---

## 2. Pre-Registered Intake Volume Gate (Anti-HN Guard)

A platform is classified as **LARGE-SCALE ELIGIBLE** (not tiny count-noise-dominated like Hacker News) if and only if:
1. Median weekly activity of the rank-$K$ entity (averaged across weeks) satisfies:
   - `stackoverflow_views`: $\ge 200$ views/week (and total top-$K$ `item_count` $\ge 5$ questions/week median at $K/2$),
   - `github_stars`: $\ge 15$ stars/week at rank $K$ (if $< 15$, flag as **COUNT-NOISE LIMITED** at $K=2,000$ and report secondary `github_activity` and/or `K=500` diagnostic explicitly labeled as post-gate),
   - `github_activity`: $\ge 25$ human events/week at rank $K$.
2. The lag-1 to lag-52 ratio of variance growth $V(52) / V(1) \ge 2.0$ (confirming substantial multi-week lasting signal rather than ~90% 1-week count noise like HN's $V(1)=2.98 \to V(52)=3.31$).

---

## 3. Pre-Registered Quantitative & Sign Hypotheses (Zero Post-Contact Tuning)

### H-EXT-1: Universal Backbone & Heavy-Tailed Lasting Change
1. **Overtaking exits:** Immediate-below-$K$ + 13-week-returning exit share $\ge 85\%$ of weekly top-$K$ exits.
2. **Crossing balance:** Pooled boundary crossing ratio $\hat{R}_{\text{bnd}} \in [0.85, 1.15]$.
3. **Heavy tails persisting to 52w:** Pooled top-$K$ `Var / (IQR/1.349)^2` at $h = 52$ weeks strictly $> 1.25$ (well above smooth Gaussian simulation $\approx 1.11$–$1.13$).

### H-EXT-2: Stochastic Volatility (Attention Clock) vs. Static Traits & Discrete Jumps
Derived from the exact closed-form attention-clock theorem ($\Delta L_{i,t} = g + \sigma_L \sqrt{u_{i,t}}\varepsilon_{i,t}$, $\log u_{i,t} \sim \text{AR}(1)(\rho_h, s_h^2)$):
1. **Within-outlet heavy tails:** $\ge 50\%$ of 13-week excess tail weight (`Var/IQR² - 1` or standardized excess kurtosis) survives entity-level scale standardization (i.e., is *within*-outlet, ruling out purely static calm-vs-wild pooling).
2. **Monotonic tail decay (slower than $1/h$):** Excess tail ratio declines from $h = 13$ to $h = 52$ weeks ($R(52) < R(13)$), ruling out pure static traits ($\rho_h = 1$).
3. **Dynamic volatility clustering:** Lag-1 and lag-4 autocorrelation of standardized absolute weekly changes $C(k) = \operatorname{Corr}(|\tilde{r}_{i,t}|, |\tilde{r}_{i,t+k}|)$ is strictly positive ($C(1) > 0.02$, $C(4) > 0.01$), ruling out pure i.i.d. discrete Poisson jumps ($C(k) = 0$).
4. **Persistent volatility temperament:** Within fixed permanent-rank tiers, volatile-third ÷ quiet-third next-half weekly variance $\ge 2.0\times$ (vs. Poisson null $\le 1.1\times$).

### H-EXT-3: Weak Diversification & Production Decomposition
1. **Stack Overflow portfolio test (`item_count` $N$ & `views/question` $E$):** Both $\gamma_N \le 0.25$ and $\gamma_E \le 0.25$ (far below the independent-items benchmark $0.50$).
2. **Stack Overflow community hypothesis:** Because tags are multi-contributor communities (like Reddit), item volume $N$ carries $> 50\%$ of lasting variance ($\sigma_L^2(N) > \sigma_L^2(E)$), *and* we report whether Stack Overflow exhibits positive decline asymmetry $D > 0$ (community hypothesis) or $D \approx 0$. (Also reported on truncation-free `item_count` $N$!)

### H-EXT-4: Forecasting & Calm-to-Volatile Coverage Tilt (Head-to-Head Model Test)
On 5 strictly prefix-trained rolling origins × $M = 39$ ensemble members across $h \in \{1, 4, 13, 26, 52\}$:
1. **Benchmark beating:** `M_P4_jump` and `M_SV_clock` beat `rank_bin` climatology on `logR CRPS` in $\ge 80\%$ of cells on every eligible platform.
2. **Coverage-tilt hypothesis (explaining Fork C's 3.9 pp tilt):**
   - Under `M_P4_jump` ($\gamma_L = 0$, static $v_i$), calm outlets (`vol_low`) show higher 90% interval coverage than volatile outlets (`vol_high`): positive tilt $\Delta c = \text{cov}_{90}(\text{vol\_low}) - \text{cov}_{90}(\text{vol\_high}) > 0$.
   - Allowing lasting volatility to scale with outlet volatility (`M_P4_gL1`, $\gamma_L = 1$, or `M_SV_clock` with dynamic volatility updating) **reduces** $|\Delta c|$ relative to `M_P4_jump` AND improves `Var/IQR²(h)` reproduction at $h = 13..52$ weeks relative to discrete jumps (`M_P4_jump`).
3. **Failure rule (honesty):** If `M_SV_clock` degrades mean `X-CRPS` by $> +1.0\%$ relative to `M_P4_jump` or fails to reduce `|Δc|`, we report that honestly and do NOT promote `M_SV_clock`.

---

## 4. Non-Amendment Rule
This file and its SHA-256 hash are recorded before any value-level query executes against `stackoverflow.posts` or `github.repo_events_per_day`. Any follow-up check not specified above will be explicitly labeled **POST HOC**.
