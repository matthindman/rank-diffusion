# Anonymized Stage 1 Proposal: Draft B

# Stage 1 blind proposal (Draft B): PNAS template and `\skel` blueprint for the 9-scalar rank-diffusion core paper

Date 2026-11-28. Read-only design. Nothing in the repository was edited. I did not open any other council member's files, any sealed path or any data file. I read only reports, the `.tex`/`.bib` sources and one results JSON (to check that the 20-seed bands exist).

---

## 0. Context, and six record gaps to close before anyone drafts

**Why this exists.** The owner wants a new PNAS architecture centred on the 9-scalar reduced model `P4_m3_9sc`. The current draft (`paper/pnas_draft.tex` v8) is built on the October "random-growth benchmark" frame and the 12-scalar Round 6 model. This blueprint replaces its structure. The human author writes every sentence; this document supplies headings, equations, table shells, figure plans, word budgets, macros, and gray `\skel` scaffolds.

**What I checked that changes the plan.** (Verified against sources; listed here because each one affects claim language.)

| # | Finding while reading | Consequence for the paper |
|---|---|---|
| G1 | `MODEL_STATUS.md` ends at §2z-eb (Round 9). Round 10A/10B (P4, C2, the 14 arms, Screen S3) have **no MODEL_STATUS entry**, and `GATE_LEDGER.md` has no P4 row. | AGENTS.md says paper numbers must be quoted from MODEL_STATUS with a section. Before drafting, append §2z-ec (Round 10A) and §2z-ed (Round 10B). Until then every P4/C2 number carries `[SOURCE: PARSIMONY §n — NOT YET IN RECORD]`. |
| G2 | `P4_m3_9sc` and `C2_9sc_pure_param` have **never run the frozen Gate v1** (SUBSTANTIVE "Refused claim" 7). | All Gate v1 cells in Table 1 for P4/C2 read `[pending]` until a logged development run. Gate wins are stated only for M0_R6. |
| G3 | The "cliff" is not measured from the 9-scalar base on every mechanism. `P5` = P4 − b_T (from 9). `A2` (−s_vol) and `A3` (−c_J) were removed from the **12-scalar** parent. `P6` removed absence from **P5** (8 → 6), not from P4. | Either soften the claim to "each of four mechanisms is necessary in the parent or in the reduced model", or (recommended) run three cheap development arms first: `P4−svol` (8), `P4−cJ` (8), `P4−abs` (7). Optional: `P4−ξ` (7; one short-run timescale). Pre-specify the same Astra/Opus noninferiority rules. |
| G4 | Several numbers in the exec summaries are **long-horizon cells**, not panel means. P4: FB −0.37% is FB h26; IG −0.83% is IG h13; RS −0.11% / head −3.83% and RC +0.45% are h52. C2: IG −1.10% (h13), RC −0.88% and RS −1.06% / head −5.14% (h52) (PARSIMONY §3, second table). | Label them "at the longest horizon" in text and tables. Never write "on Instagram" for an h13 cell. |
| G5 | P4 passes **Astra's point-estimate rule** (≤ +2.0% and ≤ 2 pp on all 119 cells). It does **not** pass Opus's stricter UB rule: worst rank-stratum UB90 is +2.13% (RC h26 outer), and RS h52 cov90 = 0.940. | Name the rule in Methods. Say "noninferior by the pre-specified point-estimate criterion" and report the UB90 column beside it. |
| G6 | Several of the five findings were measured against the **Round 6 (12-sc) null**, not P4: the S2 null for D and the hook, Track A, smooth-diffusion tail simulations, ladder counterfactual (§2z-dk, earlier model). | Either recompute against P4 (cheap, development) or label the null "the 12-scalar parent" in captions. Mixing nulls silently would be a referee catch. |

Two further checks:
- The 20-seed bands exist. `parsimony_g1_results.json` carries `q05`/`q95` per metric for M0…A6. C1/C2 bands come from `parsimony_combo_results.json` and I have not verified them.
- The Comments D interval appears two ways. It is `[+0.08, +0.19]` in SUBSTANTIVE (the cluster/co-movement bootstrap) and `[+0.11, +0.16]` in SYNTHESIS §4.2 (an entity-cluster CI). Pick one bootstrap, state it, and use it everywhere.

**Owner gates this blueprint touches (not decided here):** (i) P4 as the paper's headline model while the held-out protocol keeps R6 primary (PARSIMONY §6 options a/b/c); (ii) paper claim language, including every title and heading below; (iii) dual classification. Claude-side reversible work: the G1–G6 record entries and development arms.

---

## 1. Editorial strategy, classification and exemplar rationale

**Classification.** Dual: **Social Sciences (Social Sciences)** primary, **Physical Sciences (Applied Mathematics)** secondary. This matches Juul & Ugander (2021) among the 10/31 dual-classified exemplars. The handling editor then sits where the audience is (computational social science, media), and the stochastic-process referee pool stays reachable. Statistical physics readers come through the Applied Mathematics classification and the citations (Atlas models, rank dynamics, Mallmin 2026). Do not list Physics: it invites "where is the derivation?" refereeing.

**Target editors and referees (by type, not by name).** (a) A computational-social-science or communication editor who cares about concentration and platform power. (b) Referees from rank-based diffusions/SPT (Fernholz line), from collective attention (Gleeson, Iñiguez, Wu–Huberman line), and from forecasting/proper scoring.

**Budget (recommended: 9 pp, inside the 12-pp cap, at the exemplar median).**

| Element | Words | Notes |
|---|---:|---|
| Significance | 105–115 | median of exemplars 116 |
| Abstract | 205–215 | median 211; 3–4 quantitative anchors max |
| Introduction (unheaded) | 650 | 4 paragraphs, ends "Here we…" |
| Results | 3,000 | 6 claim-sentence subsections |
| Discussion | 900 | Results:Discussion ≈ 3.3 (George/Mallmin range 3.3–4.0) |
| Materials and Methods | 850 | logic of procedures; detail in SI |
| Captions + table notes | ~750 | |
| **Body total** | **≈5,400** | + 4 figures + 1 table ≈ 9 pp |
| References | ~50 | |

The 6-page preferred length cannot hold the ablation ladder and the departures at once. The Juul 6-pp model shows what would be lost: the departures section would have to move to the SI, which guts the "benchmark" half of the argument.

**How specific exemplars shape choices.**
- **Mallmin et al. 2026** (`mallmin2026`, PNAS, "Fluctuating growth rates link turnover and unevenness"). This is the closest structural twin: a fluctuating-growth model linking turnover to unevenness. Copy its claim-sentence headings (5 of 6), its main-text model in words plus one equation set, and its Discussion length (~1,270). Cite it in the Intro as the ecological analogue.
- **George & O'Dwyer** (11 pp). Copy the "despite its look, the model has only N parameters" sentence after the equations, a rival model in the same panel as the data, and ~590-word Methods.
- **Sireci, Juul, Xue.** Organize rivals and ablations **by inference beside the data** (Fig. 3 and Table 1 sit in Results, not in a separate "model comparison" section). Xue's ablation logic ("remove the feedback and the scaling disappears") is our Fig. 3 rhetoric.
- **Sun, Caccioli & Livan 2023** (PNAS 120:e2305196120, [ADD BIB `sun2023`]). A rank-transition model with lock-in at the top in academia is the contrast case: in our panels the top turns over **fastest** on FB and Reddit Comments. One Intro clause and one Discussion sentence.
- **Gelastopoulos, Sage & van de Rijt 2025** (PNAS 122:e2408163122, [ADD BIB `gelastopoulos2025`]). Reinforcement versus heterogeneity is exactly our s_vol / homogeneous-growth axis. Cite it where we say heterogeneity is in **volatility**, not in growth rates.
- **Gleeson et al. 2014** (`gleeson2014`), **Peng, Romero & Horvát 2022** ([ADD BIB `peng2022`]). Cross-platform collective attention precedent; Intro paragraph 2.
- **Fig. 1 with a schematic** (18/31): phenomenon plus mechanism on one figure.
- **Discussion closes on outlook** (Juul pattern). The current v8 ends on a procedural protocol sentence; do not repeat that.
- **No novelty or priority language** (PNAS policy). Cite Hindman 2018 ch. 5 (`hindman2018`) openly, numbered, neutral, once in the Intro and once in the Discussion.

---

## 2. Candidate titles (ranked)

1. **"Nine parameters describe both turnover and individual movement in online attention"** ← *recommended*
2. "Rare large moves and persistent differences in volatility govern turnover in online attention"
3. "A minimal random-growth model links the stable hierarchy of online attention to the movement of its members"
4. "Random growth with rare jumps and unequal volatility reproduces turnover on three platforms"
5. "Stable hierarchies and churning leaders of online attention from heterogeneous random growth"

**Why #1.**
- It is declarative (PNAS titles state findings).
- It names the paper's two-scale claim (turnover = macro; individual movement = micro).
- "Describe" is honest for development data, where "predict" would imply held-out confirmation.
- It is platform-agnostic, so adding YouTube, Wikipedia or Reddit 2023–24 later does not break it.
- It avoids the jargon the T3 report warns about ("grammar", "ladder", "worlds").

Risk: "nine parameters" invites the G-ledger objection (Objection 1, §8), so the parameter ledger must be airtight.

#2 is the best fallback if the owner prefers a mechanism title over a parsimony title. #4 hard-codes "three platforms" and ages badly once YouTube arrives.

**Do not use:** "grammar" (undefined jargon; reads as hype), "model collapse" (an ML term with another meaning), "universal", "for the first time", any "How…" title.

---

## 3. Core argument and model-spine strategy

### 3.1 The one-sentence spine
*A stationary random-growth model with nine moment-estimated parameters reproduces both the turnover of four platform hierarchies and calibrated forecasts for their members. Each of its non-trivial mechanisms matches an independently measured fact, and removing any one breaks either turnover or forecasts. Used as a benchmark, it isolates where platforms depart from homogeneous growth.* (This is the architect's statement, not paper prose.)

### 3.2 Three-act structure (maps onto the Results)

| Act | Results § | Job | Display |
|---|---|---|---|
| I. Puzzle | R1 | Stable rank–size curve, churning members; exits are overtaking, not death | Fig. 1A–B |
| II. Minimal model | R2–R5 | Nine parameters in five mechanisms; each mechanism ↔ one fact; ablation cliff | Fig. 1C–D, Fig. 2, Fig. 3, Table 1 |
| III. Benchmark | R6 | What homogeneous growth misses: Reddit decline asymmetry (+ S3 comparator), secular deconcentration, forecasting boundary | Fig. 4 |

### 3.3 Mechanism ↔ fact ↔ ablation map (the paper's backbone; reuse as SI Table S3)

| Module (scalars) | Independent fact (measured without the model) | Ablation that removes it | What breaks | Source |
|---|---|---|---|---|
| Lasting core σ_L (1), β = 0 | Size offers little diversification (γ_N 0.065–0.078, γ_E 0.042–0.120 vs 0.50) | A1/P4: β = 0 | Nothing (−0.01% mean; restriction, not law) | SUBST F2; PARS §3 |
| Rare lasting jumps c_J (1) | Var/IQR²-implied = 1.6–2.3× at 52 w; Track A starves exits 29–68% | A3_s2var (c_J = 0) | RC h52 head CRPS +6.81% (UB +11.71%), head cov90 0.854, IG r1 0.814 | SUBST F1; PARS §3–4 |
| Short-run turbulence φ, a_ξ, a_obs, b_T (4) | Short-run noise steepens down the ranks; pooled relaxation not single-exponential | P5 (b_T = 0) | RC r1 0.000→0.179, RS r1 0.100→0.254, deps halve, RC h52 vol_hi +3.21% | PARS §1, §4 |
| Volatility temperament s_vol (1) | Split-half r 0.62–0.68 vs placebo 0.00–0.04; thirds differ 2.85–3.85× | A2_svol0 | mean +3.26%, vol_low RS h1 +19.43%, quiet cov90 0.985 | SUBST F3 (labelled F5 in that file); PARS §3 |
| Intermittent absence a_abs, b_abs (2) | IG exits 76% immediate + 22% returning | P6 (from P5) | IG returning 26.5%→0.0%, IG dep 0.0594 vs 0.1382 | PARS §4 |
| *Not in the model* | Reddit D +0.132/+0.222; head share 50.2→34.0% | — | P4 gives D ≤ 0 and RS head share 0.499 | SUBST F3–F4; PARS §4 |

The table makes the "five findings" and the "nine scalars" a **single story** rather than two papers. This is the main architectural decision. Findings 1–3 *justify* mechanisms; Findings 4–5 are what the stationary model *cannot* do.

### 3.4 How to place the comparators
- **M0_R6 (12 sc):** "the parent". It appears only in Table 1 and in Methods as the model from which P4 is a nested restriction. Gate v1 wins are reported for M0_R6 only (G2).
- **Model A (~500 parameters):** one row in Table 1 (Gate v1 only) plus one Intro/Discussion clause: 50× fewer parameters at comparable Gate v1, within the S1 noise floor (paired SE 0.010–0.020). Do not say "beats": R6 trails Model A on IG (0.306 vs 0.257).
- **C2_9sc_pure_param:** the analytical twin, in the R5 paragraph and the Table 1 row. Message: forecast skill lives in the nine-parameter SDE itself; the data-derived drift refinement is what keeps long-run departures (RC dep 0.0127 vs C2 0.0074, EMP 0.0159). Present the equations in R2 as the closed-form SDE (= C2). State that P4 replaces the closed-form drift and Gaussian innovations with two data-derived refinements.
- **Common-S3 (14–15 sc):** **only** in R6 and Fig. 4A, as "one step beyond the benchmark": persistent drift plus fading surges, fitted without D. It reproduces 70–110% of Reddit D out of moment (+0.149 vs +0.132; +0.163 vs +0.222). Its limits are stated in the same paragraph (leverage 0.89 vs 1.11–1.13; IG sign). It must never compete for the headline.
- **Classic literature rivals (Suite B, Oct SI atlas):** one sentence in R1 (crossing ratio rules out random rank jumps 1.56) plus SI §S16. The suites stay separate (different estimator conventions).

### 3.5 Drop-in modularity for future platforms
1. **Platform registry.** A single `panels` table (SI Table S1) and a single `\input{keynumbers_9sc}` file shared by main and SI. Every per-platform macro uses the code `FB | IG | RC | RS` plus reserved `YT | WP | RB` (Reddit bridge).
2. **Evidence-tier column everywhere.** Each per-platform table row and figure marker carries a tier: `Development` (open marker) or `Held-out` (filled marker, reserved). The legend slot exists now and is empty.
3. **Figures as platform small-multiples in a fixed order** (FB, IG, RC, RS, then held-out). Plotting code reads the registry, so adding a platform adds a facet column with no layout redesign. Use 4-wide grids that reflow to 2×4 or 2×3.
4. **Table 1 pools "development panels (n = 4; 119 cells)".** Per-platform detail lives in SI Table S8. A held-out column group can be appended without altering development numbers.
5. **Theory stays platform-free:** units = "pages, accounts, communities, channels, articles"; measure = "recorded activity". The Methods data paragraph uses a fixed template (unit / measure / K / T / universe / noise floor / caveats) that a new platform fills.
6. **Discussion outlook slot (D5)** is written so a later version swaps the sentence on what untouched panels will test for one reporting the result.
7. **No platform-specific heading.** Findings that are Reddit-specific say so inside the subsection, not in the heading.

### 3.6 Terminology rules (from T3 §3.6; define at first use)
| Avoid | Use |
|---|---|
| ladder | rank–size curve; spacing of the curve |
| worlds | simulated hierarchies / simulations |
| grammar, collapse | model, minimal model; breaks / fails |
| `Goal 1 / Goal 2` | collective structure / individual forecasts |
| permanent rank (undefined) | "long-run rank (a unit's rank by average activity over the whole period)", defined once |
| jump / surge without timescale | "rare large lasting move" (≤ 52 w cannot tell permanent from slow-fading; caveat sentence) |
| X-CRPS | "forecast error (continuous ranked probability score)", defined once |

---

## 4. Main-text display items

### Fig. 1 — "Stable curves, churning members, and the model" (double column, 4 panels)
- **A. Stable shape.** Four small multiples. Log activity relative to rank K vs log rank, one curve per block (half-years FB/IG; years Reddit); curves nearly overlap. Overlay three named Reddit trajectories on RS (`r/AskReddit`, `r/shitposting` #4,787→#2, `r/antiwork`) as thin coloured paths. On FB, anonymized traces only (owner rule: CrowdTangle aggregates and Page IDs, no names). Plain y-label: "activity relative to the K-th unit (log)".
- **B. Churning members.** Share of the top-k replaced between blocks vs k (top 10, K/64 … K/2) per panel. Data = dots; P4 20-seed median and q05–q95 = band. Inset text: exits that are still active below K (96%, 76% + 22% returning, 99%, 99%).
- **C. Schematic (code-drawn).** One simulated unit's weekly log activity split into stacked tracks: lasting level (smooth plus one jump at t*), passing wave, weekly noise, absence gaps (gray). Each track is labelled with its parameter (σ_L; c_J; φ, a_ξ; a_obs). A side inset shows log noise SD vs log rank (slope b_T) and absence probability vs rank (a_abs, b_abs). The volatility multiplier is shown as two units with v_i high and low. Drawn by matplotlib from a seeded simulation with P4 parameters (AI-figure policy compliant).
- **D. One model, two uses.** Left: simulated hierarchy (turnover) arrow. Right: a 1–52-week forecast fan for one Reddit community, 90% interval vs realized path.
- **Draft caption skeleton (structural, not prose):** "Fig. 1. (A) Rank–size curves by block, four panels; named Reddit trajectories. (B) Share of top-k replaced between blocks; dots data, bands 20 simulations of the 9-parameter model (median, 5–95%). (C) The model's five mechanisms on one simulated unit. (D) Same parameters: simulated hierarchy and one unit's forecast."

### Fig. 2 — "What moves a page or community" (4 panels)
- **A. Heavy-tailed lasting change.** Var / IQR-implied Var vs horizon h = 1…52 per panel. Lines: data; smooth-diffusion simulation (→1.11–1.13); P4 band `[TO COMPUTE for P4; G6]`. Gaussian reference = 1.
- **B. Turnover needs the tail.** Weekly top-K exits per panel: observed; Track A (typical-movement fit; −29…−68%); P4 (band); A3 (c_J = 0). Dot plot with platform on the x axis.
- **C. Volatility is a trait.** Within permanent-rank tiers, next-half weekly variance of the quiet/middle/volatile thirds (ratio 2.85–3.85×). Placebo band shaded. Split-half r per panel annotated.
- **D. Size offers little protection.** γ_N and γ_E with CIs (RC, RS; FB quarterly, flagged as a narrow range) against the 0.50 independent-items line. Firm exponents (0.15–0.20) are **not plotted**. The caption says why (different quantity; SI §S10; Refused claim 4).

### Fig. 3 — "Removing any mechanism breaks turnover or forecasts" (the centrepiece; 3 panels)
- **A. Full ablation heatmap** (no cell selection). Rows = 14 arms ordered by free scalars (M0 12; A5, A6 12; P1, P2, A1, A2, A3 11; P3 10; P4, C1, C2 9; P5 8; P6 6) plus the G3 arms when run. Columns = 17 panel×horizon cells × 7 strata (119) grouped by panel, then horizon, then stratum. Diverging colour = Δ forecast error vs M0 (%), capped ±5%. Hatch where |Δcov90| > 0.02. Outline P4.
- **B. Collective signatures.** Four rows (RC rank-1 churn; RS rank-1 churn; RC weekly departures; IG returning share of departures). Per arm, a median dot with a q05–q95 bar (20 seeds); vertical line at the observed value. This shows P5 and P6 failing where the heatmap looks benign (P5 mean −0.03%).
- **C. Complexity frontier.** x = free scalars (6, 8, 9, 10, 11, 12; Model A on a broken axis at ~500, Gate v1 only); y = worst-stratum Δ forecast error (UB90). Marker fill = collective signatures pass/fail. The cliff at 9→8 should be visible.

### Fig. 4 — "What homogeneous growth misses" (4 panels)
- **A. Declines persist on Reddit.** Next-year change by this-year change decile, relative to each panel's own homogeneous null. Lines: data with cluster bands; homogeneous model; Common-S3 (Reddit). D with CI printed per facet. IG shown, opposite sign.
- **B. Where it lives.** D split into item volume N and per-item reach E (stacked, per panel); markers for the volume-retention partial r vs shuffle 95th percentile (RC +0.080, RS +0.073 vs +0.023; FB +0.008, IG +0.021).
- **C. First place is not share.** `r/AskReddit` and `r/memes`: weekly rank-1 strip (209/213; 196/212) above their share series (11.3→4.9%; 7.0→1.8%).
- **D. Secular deconcentration.** Re-selected RS top-78 share by year (50.2, 49.8, 41.8, 34.0%) with the P4/S2 stationary band (2022: 56.6% [49.0, 64.2]); RC top-195 alongside. A small sub-panel shows the identity share = item share × relative karma per item (22.4→8.7%; 2.25×→3.92×).

### Table 1 — "Each mechanism earns its place" (single table, pooled over the development panels)

| Model | Free scalars | Non-parametric objects | Gate v1 FB / IG / RC / RS | Mean Δ forecast error | Worst stratum Δ (UB90) [cell] | max \|Δcov90\| | Collective signature that fails (sim vs obs) | Pre-specified verdict |
|---|---:|---|---|---:|---|---:|---|---|
| Persistence baseline | 0 | — | 0.147 / 0.869 / 0.158 / 0.165 | — | — | — | — | ref |
| Model A (legacy) | ~500 | knots | 0.103 / 0.257 / 0.123 / 0.188 | — | — | — | — | ref |
| Parent M0_R6 | 12 | pool + drift refinement | 0.089 / 0.306 / 0.113 / 0.178 | 0 | 0 | 0 | — | ref |
| **P4 (this paper)** | **9** | pool + drift refinement | `[pending G2]` | −0.01% | +0.89% (+2.13%) [RC h26 outer] | 0.014 | IG r1 0.775 vs 0.392 | NI pass (point) |
| C2 analytical | 9 | none | `[pending G2]` | −0.19% | +1.54% (+2.36%) [RS h1 head] | 0.019 | RC dep 0.0074 vs 0.0159 | NI pass; collective trade-off |
| P5: b_T = 0 | 8 | as P4 | — | −0.03% | +3.21% (+3.54%) [RC h52 vol_hi] | 0.041 | RC r1 0.179 vs 0.028; RS dep 0.0050 vs 0.0123 | **fail** |
| P6: + no absence | 6 | as P4 | — | −0.01% | +3.23% (+3.68%) [RC h52 vol_hi] | 0.038 | IG returning 0.0% vs 22%; IG dep 0.059 vs 0.138 | **fail** |
| A2: s_vol = 0 | 11 | as M0 | — | +3.26% | +19.43% (+22.62%) [RS h1 vol_lo] | 0.075 | — | **fail** |
| A3: c_J = 0 | 11 | as M0 | — | +0.20% | +6.81% (+11.71%) [RC h52 head] | 0.068 | IG r1 0.814 vs 0.392 | **fail** |
| (G3 arms from P4) | 8/8/7 | as P4 | — | `[TO RUN]` | | | | |
| Common-S3 (asymmetry) | 14–15 | as M0 | 0.091 / 0.304 / 0.124 / 0.198 | — | — | — | reproduces Reddit D +0.149 / +0.163 | comparator |

Table notes (structural):
- Δ vs M0_R6 over 17 panel×horizon cells × 7 strata (119), 5 rolling origins × 39 members, development data.
- Verdict rule: point estimate ≤ +2.0% and |Δcov90| ≤ 0.02 on every cell, plus collective signatures preserved. Pre-specified in council memos before execution.
- Gate v1 paired SE 0.010–0.020 (Round 10A S1).
- "pool" = 4,096-point innovation quantile grid; "drift refinement" = 6-step projection onto 7 knots.
- All models take the observed initial rank–size curve as input.

Future platforms: append a "held-out" column group; never alter development cells.

---

## 5. Main-text equations

Keep **5 display equations** in the main text (George/Kawakatsu light end; Mallmin puts 14 of 35 before Methods). Everything else goes to SI §S3–S5. Notation: unit i, week t, log activity X, long-run rank coordinate z = log(rank/N), z_K at rank K.

**Main text (R2):**

```latex
% (1) observation: what we see each week
X_{it} = L_{it} + \xi_{it} + \sigma_{\mathrm{obs}}(z_{it})\sqrt{v_i}\,\varepsilon_{it},
\qquad \Pr(\text{absent}_{it}) = p_{\mathrm{abs}}(z_{it})

% (2) lasting level: smooth random growth, rare large moves, and a rank-dependent drift
L_{i,t+1} = L_{it} + g(z_{it}) + \sigma_L\,\eta_{it} + B_{it}\,\sigma_J(z_{it})\,Z_{it},
\qquad B_{it}\sim\mathrm{Bernoulli}(\lambda_J)

% (3) passing wave
\xi_{i,t+1} = \phi\,\xi_{it} + \sqrt{V_\xi(z_{it})\,(1-\phi^2)}\,\sqrt{v_i}\,\nu_{it}

% (4) how noise, jumps and absence depend on rank (one shared slope b_T)
\log\sigma_{\mathrm{obs}}(z) = a_{\mathrm{obs}} + b_T (z-z_K),\quad
\tfrac12\log V_\xi(z) = a_\xi + b_T (z-z_K),\quad
\sigma_J^2(z) = c_J\, s_T^2(z),\quad
\operatorname{logit} p_{\mathrm{abs}}(z) = a_{\mathrm{abs}} + b_{\mathrm{abs}}(z-z_K),\quad
\log v_i \sim \mathcal N(\cdot,\, s_{\mathrm{vol}}^2),\ \mathbb E[v_i]=1

% (5) the balance that links movement to the stable curve (rank-based diffusion; closed form)
g(k) = -\frac{d}{dk}\!\left[\frac{k\,\bigl(\sigma_L^2 + \lambda_J\,\sigma_J^2(k)\bigr)}{2\,S_k}\right]
```

**Interpretive scaffolding (as `\skel`, not prose):**
- after (1)–(3): one sentence per equation, in plain words (lasting / passing / weekly).
- after (4): George-style parameter count, "nine numbers: σ_L, c_J, φ, a_ξ, a_obs, b_T, s_vol, a_abs, b_abs".
- after (5): S_k is the local slope of the observed curve, an input. Fixed conventions: λ_J = 0.02/wk, s_T capped at rank K. β = 0 and b_ξ = b_obs = b_T are the restrictions.
- Cite `fernholz2002`, `banner2005`, `ichiba2011`, `fernholzfernholz2020` at (5).

**SI only:**
- variogram moment D_b(h) = 2σ²_obs,b + 2V_ξ,b(1−φ^h) + s²_L,b h
- jump-gap estimator for c_J
- split-half s_vol estimator
- absence logit WLS
- drift refinement iteration
- starting-curve deconvolution
- two-state Kalman filter and volatility posterior
- CRPS definition
- exact [x₍₂₎, x₍₃₈₎] interval
- crossing-balance ratio
- D = p_fall − p_rise and its additive split D = D_N + D_E
- share identity share = (item share) × (relative per-item activity)
- Common-S3 surge and drift equations

---

## 6. Paragraph-by-paragraph `\skel` blueprint (main text)

Tags: `\Obs` [Observed], `\Mod` [Model-based], `\Abl` [Ablation], `\Dev` [Development]. Source shorthands:
- `SUBST` = `SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md`
- `PARS` = `PARSIMONY_ABLATION_REPORT.md`
- `R10A` = `ROUND10A_REPORT.md`
- `SYN` = `SYNTHESIS_ROUNDS_1_TO_9_2026-11-27.md`
- `MS` = `MODEL_STATUS.md`
- `[REC]` = needs the G1 record entry before citing.

### Significance (105–115 words)
```latex
\begin{skel}
\item \textbf{JOB:} stakes first; undergrad-readable; distinct from Abstract; no model jargon
\item \textbf{CLAIMS:} \Obs{} leaders of online attention change constantly, overall shape barely moves; \Mod{} nine numbers per platform reproduce both; \Abl{} each mechanism needed; \Mod{} benchmark exposes Reddit's sticky declines + leaders losing share while keeping first place
\item \textbf{NUMBERS \& SOURCES:} at most 1: r/AskReddit \#1 in 209/213 wk, share 11.3\%$\to$4.9\% (SUBST F4)
\item \textbf{CITES:} none (PNAS: no refs in Significance)
\item \textbf{CAVEATS:} no ``predict''; ``describe/reproduce''; no ``first''; no causal word for the 2021 redesign; platforms named once
\item \textbf{TRANSITION:} n/a
\end{skel}
```

### Abstract (205–215 words)
```latex
\begin{skel}
\item \textbf{JOB:} puzzle $\to$ data $\to$ model $\to$ necessity $\to$ departures $\to$ scope; 4 anchors max
\item \textbf{CLAIMS:} \Obs{} four panels, 3 platforms; stable curve, churning members; exits = overtaking; \Mod{} 9-parameter random growth (lasting + rare large moves + passing waves + rank-dependent noise + unit volatility + absence), every parameter from a declared moment; \Abl{} drop any mechanism $\to$ turnover or forecasts fail; \Dev{} forecast error within 0.01\% of a 12-parameter parent across 119 cells; \Mod{} departures: Reddit declines persist $\approx$3$\times$ gains; leaders lose share while holding rank
\item \textbf{NUMBERS \& SOURCES:} exits still active 96--99\% FB/Reddit (SUBST F1); $-0.01\%$ / 119 cells (PARS \S3) [REC]; $D=+0.13/+0.22$ (SUBST F3); top-78 share 50.2$\to$34.0\% (SUBST F4)
\item \textbf{CITES:} none
\item \textbf{CAVEATS:} label rolling-origin development evaluation; no held-out claim; IG opposite sign not hidden (half-clause or omit, never contradict); ``nine estimated parameters plus the observed initial curve''
\item \textbf{TRANSITION:} n/a
\end{skel}
```

### Introduction (unheaded; 650 words; 4 paragraphs)
```latex
% I1 (~170) — the puzzle
\begin{skel}
\item \textbf{JOB:} open on concentration + churn coexisting; why it matters (voice, entrenchment claims)
\item \textbf{CLAIMS:} \Obs{} steep stable rank--size curves on every large platform; \Obs{} members replaced fast (15--35\% of top sets between blocks FB/Reddit); entrenchment claims rarely tested against chance
\item \textbf{NUMBERS \& SOURCES:} 15--35\% (SUBST opening; MS \S2z-cu); FB rank-1 changes 52\% of weeks (SYN \S4.2 EMP 0.518)
\item \textbf{CITES:} \cite{hindman2009,webster2012,yang2020,hagar2022,iniguez2022,batty2006}
\item \textbf{CAVEATS:} ``activity'' = recorded interactions/karma, not views; define once
\item \textbf{TRANSITION:} theory exists for stable curves from random growth $\to$ I2
\end{skel}

% I2 (~190) — two literatures that do not meet
\begin{skel}
\item \textbf{JOB:} macro random-growth / rank-based diffusion vs micro popularity forecasting; name the gap neutrally
\item \textbf{CLAIMS:} macro side explains stationary shape + turnover, seldom forecasts units; micro side forecasts items, ignores the hierarchy; firm/income analogues need heterogeneity or scale dependence; ecology analogue links turnover to unevenness
\item \textbf{NUMBERS \& SOURCES:} none
\item \textbf{CITES:} macro \cite{gibrat1931,champernowne1953,gabaix1999,gabaix2009,fernholz2002,banner2005,ichiba2011,fernholzfernholz2020,gllm2016,luttmer2011,mallmin2026,bakersmyth2026}; firms \cite{stanley1996,amaral1997,riccaboni2008}; micro \cite{wu2007,ratkiewicz2010,gleeson2014,salganik2006,bentley2007,acerbi2014}; [ADD BIB peng2022, sun2023, gelastopoulos2025]
\item \textbf{CAVEATS:} no ``no one has''; contrast with Sun 2023 lock-in at top = one clause only
\item \textbf{TRANSITION:} earlier web-traffic work proposed churn sustains concentration $\to$ I3
\end{skel}

% I3 (~120) — lineage + open questions
\begin{skel}
\item \textbf{JOB:} neutral numbered cite of ch.~5; state the 2 open questions
\item \textbf{CLAIMS:} prior stochastic-growth account of web traffic (ref N, ch.~5); open: (i) what is the smallest model that gets both the hierarchy's turnover and individual forecasts right; (ii) what does it miss
\item \textbf{NUMBERS \& SOURCES:} none
\item \textbf{CITES:} \cite{hindman2018} (ch.~5, pp.\ [VERIFY]); \cite{martin2016} (limits to prediction)
\item \textbf{CAVEATS:} lineage, not priority; \texttt{\textbackslash iffinal} first-person through line only in final version
\item \textbf{TRANSITION:} $\to$ ``Here we''
\end{skel}

% I4 (~170) — Here we
\begin{skel}
\item \textbf{JOB:} preview design + 3 results; define ``homogeneous growth'' once
\item \textbf{CLAIMS:} four weekly panels (FB pages, IG accounts, Reddit comments, Reddit submissions); one model, 9 moment-estimated parameters, same code in data and simulation; (1) reproduces turnover + calibrated forecasts; (2) each of 4 non-trivial mechanisms necessary; (3) benchmark isolates Reddit asymmetry + secular deconcentration
\item \textbf{NUMBERS \& SOURCES:} panel sizes via macros (\texttt{\textbackslash KFB} \dots)
\item \textbf{CITES:} \cite{crowdtangle,baumgartner2020}
\item \textbf{CAVEATS:} ``development panels; untouched platforms reserved for confirmation''
\item \textbf{TRANSITION:} $\to$ Results R1
\end{skel}
```

### Results (3,000 words; 6 subsections)

**R1. "Leaders turn over while the rank–size curve holds its shape"** (400 w; Fig. 1A–B)
```latex
% R1.1 (~150) — data + stable shape
\begin{skel}
\item \textbf{JOB:} introduce the four panels in one pass; show shape stability
\item \textbf{CLAIMS:} \Obs{} curves overlap across blocks on all 4 panels
\item \textbf{NUMBERS \& SOURCES:} T, K per panel (macros); FB rank-54 / rank-3,500 gap 4.0, 3.9, 4.0 log units (MS \S2z-cu; pnas\_draft v8 l.118)
\item \textbf{CITES:} \cite{crowdtangle,baumgartner2020,gaffney2018}
\item \textbf{CAVEATS:} IG = query-censored panel modelled only via the censoring apparatus (MS \S2z-c); FB = Era A, daily noise floor; ``long-run rank'' defined here
\item \textbf{TRANSITION:} shape steady, members not $\to$ R1.2
\end{skel}

% R1.2 (~150) — churn by depth
\begin{skel}
\item \textbf{JOB:} quantify membership churn; preview ``top turns over fastest''
\item \textbf{CLAIMS:} \Obs{} FB and RC: head turns over faster than body; RS flat below top 10; IG no gradient
\item \textbf{NUMBERS \& SOURCES:} FB K/64 31.5\% vs K/2 20.5\%; RC 20.9 vs 15.4 (SUBST F2 table; \texttt{round6\_meta}); n = 54--195 head units
\item \textbf{CITES:} \cite{evans2011,acerbi2014}
\item \textbf{CAVEATS:} top-10 rests on 7--9 events, no bands $\to$ headline uses K/64 vs K/2
\item \textbf{TRANSITION:} how do units leave? $\to$ R1.3
\end{skel}

% R1.3 (~100) — exits are overtaking
\begin{skel}
\item \textbf{JOB:} establish that turnover = crossing, not death; rule out rank-jump rivals
\item \textbf{CLAIMS:} \Obs{} nearly every exit still active below K; \Mod{} crossing ratio $\approx$ continuous-growth value; random rank jumps overshoot
\item \textbf{NUMBERS \& SOURCES:} 95.7/98.9/99.2\% immediate, IG 76.2 + 21.8 returning (SUBST table); ratio 0.94 [0.86, 1.04]; rank jumps 1.56, local swaps 0.88 (SUBST F1; MS \S2z-dc)
\item \textbf{CITES:} \cite{fernholzfernholz2020,iniguez2022}
\item \textbf{CAVEATS:} ratio is near-automatic for continuous growth; fixed-curve rank diffusion also passes (1.05) $\to$ say so in same paragraph (Refused 3)
\item \textbf{TRANSITION:} need a model of movement $\to$ R2
\end{skel}
```

**R2. "Nine parameters in five mechanisms"** (550 w; Fig. 1C–D; Eqs. 1–5)
```latex
% R2.1 (~180) — model in words, then Eqs 1--3
\begin{skel}
\item \textbf{JOB:} assumptions in words $\to$ equations (Mallmin/George three-step)
\item \textbf{CLAIMS:} \Mod{} weekly log activity = lasting level + passing wave + weekly noise; lasting level = smooth growth + rare large moves; units differ in volatility; units can go silent and return
\item \textbf{NUMBERS \& SOURCES:} $\lambda_J = 0.02$/wk fixed (SYN \S2.2)
\item \textbf{CITES:} \cite{gibrat1931,gabaix2009,working1960}
\item \textbf{CAVEATS:} ``rare large moves'' $\le$52 w cannot be told from slow-fading surges (Refused 2) --- one caveat sentence
\item \textbf{TRANSITION:} rank dependence $\to$ Eq 4
\end{skel}

% R2.2 (~150) — Eq 4 + parameter count
\begin{skel}
\item \textbf{JOB:} rank dependence through one shared slope; George-style ``only nine numbers''
\item \textbf{CLAIMS:} \Mod{} smaller units noisier at one common rate $b_T$; lasting volatility size-free ($\beta=0$); volatility multiplier $v_i$; absence logit in rank
\item \textbf{NUMBERS \& SOURCES:} 1+1+4+1+2 = 9 (PARS \S5); restrictions vs parent: $\lambda_{\rm exit}=0$, $\beta=0$, $b_\xi=b_{\rm obs}$ (PARS \S1)
\item \textbf{CITES:} \cite{gelastopoulos2025} [ADD BIB]
\item \textbf{CAVEATS:} list conventions + inputs explicitly here, full ledger in SI Table S2 (Objection 1)
\item \textbf{TRANSITION:} where the stable curve comes from $\to$ Eq 5
\end{skel}

% R2.3 (~120) — Eq 5: the balance
\begin{skel}
\item \textbf{JOB:} link movement to structure; say what is input vs output
\item \textbf{CLAIMS:} \Mod{} rank-dependent drift balancing spread at each rank holds the curve; observed curve = input $\to$ shape is not a test; real tests = turnover by depth, rank-1 churn, departure mix, head share
\item \textbf{NUMBERS \& SOURCES:} none
\item \textbf{CITES:} \cite{fernholz2002,banner2005,ichiba2011,fernholzfernholz2020,fernholzkoch2021}
\item \textbf{CAVEATS:} Refused 1 verbatim in spirit: model does not derive the curve
\item \textbf{TRANSITION:} estimation $\to$ R2.4
\end{skel}

% R2.4 (~100) — estimation + two uses
\begin{skel}
\item \textbf{JOB:} moments, not scores; one parameter set $\to$ simulation + filter
\item \textbf{CLAIMS:} \Mod{} every scalar from a declared moment (variogram by long-run-rank band; split-half volatility; absence rates); nothing tuned to a score; same parameters drive simulation and a two-state Kalman filter (Fig 1D)
\item \textbf{NUMBERS \& SOURCES:} SYN \S2.2--2.3
\item \textbf{CITES:} \cite{abowd1989,gourieroux1993} + [ADD BIB durbin2012 or harvey1989]
\item \textbf{CAVEATS:} two data-derived refinements in P4 (drift polish, innovation pool); analytical twin C2 has none $\to$ R5
\item \textbf{TRANSITION:} test each mechanism against a fact $\to$ R3
\end{skel}
```

**R3. "Rare large moves drive turnover, while the quiet majority sets forecasts"** (450 w; Fig. 2A–B)
```latex
% R3.1 (~170) — heavy tails persist to a year
\begin{skel}
\item \textbf{JOB:} show lasting change is heavy-tailed at 13--52 w
\item \textbf{CLAIMS:} \Obs{} Var/IQR-implied ratio well above Gaussian to 52 w on every panel; smooth diffusion decays to $\approx$1.1; typical unit moves 15--40\% less than a Gaussian walk with the same variance
\item \textbf{NUMBERS \& SOURCES:} 52 w: RS 2.34, FB 1.58, RC 1.98; IG 26 w 1.71; smooth 1.11--1.13 (SUBST F1 table; MS \S2z-dz)
\item \textbf{CITES:} \cite{stumpf2012,eisler2008}
\item \textbf{CAVEATS:} $h=1$ ratios inflated by spikes + band mixing $\to$ evidence at 13--52 w; FB head $\approx$0
\item \textbf{TRANSITION:} what that does to turnover $\to$ R3.2
\end{skel}

% R3.2 (~150) — typical-movement fit starves exits
\begin{skel}
\item \textbf{JOB:} tension: forecasts ruled by typical units, turnover by the tail
\item \textbf{CLAIMS:} \Mod{} fitting only typical movement cuts simulated exits by a third to two thirds; adding rare large moves restores them
\item \textbf{NUMBERS \& SOURCES:} Track A: FB $-32\%$, IG $-29\%$, RC $-65\%$, RS $-68\%$ (SUBST F1; MS \S2z-dz--ea); P4 dep vs EMP (PARS \S4) [REC]
\item \textbf{CITES:} --
\item \textbf{CAVEATS:} Track A also refit short-run noise $\to$ shortfall is a calibration gap, not a causal share (Refused 2); null = parent unless recomputed (G6)
\item \textbf{TRANSITION:} cost of dropping the tail in forecasts $\to$ R3.3
\end{skel}

% R3.3 (~130) — the A3 head result
\begin{skel}
\item \textbf{JOB:} show aggregate averages hide the head failure
\item \textbf{CLAIMS:} \Abl{} removing rare large moves looks harmless on average, fails at the head of Reddit Comments at 52 w and in IG rank-1 churn
\item \textbf{NUMBERS \& SOURCES:} A3: $+0.20\%$ mean; RC h52 head $+6.81\%$ (UB $+11.71\%$); head cov90 0.922$\to$0.854; IG r1 0.618$\to$0.814 vs 0.392 (PARS \S1, \S3)
\item \textbf{CITES:} [ADD BIB gneiting2007]
\item \textbf{CAVEATS:} ablation from 12-sc parent (G3); 5 origins $\to$ UB90 via $t_{0.90,4}$
\item \textbf{TRANSITION:} second fact: units differ in how much they move $\to$ R4
\end{skel}
```

**R4. "Volatility is a lasting trait of each page and community, and size buys little protection"** (550 w; Fig. 2C–D)
```latex
% R4.1 (~180) — temperament
\begin{skel}
\item \textbf{JOB:} establish persistent unit volatility, model-free
\item \textbf{CLAIMS:} \Obs{} within a long-run-rank tier, past-volatile third stays volatile; not count noise; predicts forecast-miss size to a year
\item \textbf{NUMBERS \& SOURCES:} 2.85--3.85$\times$ next-half variance; split-half 0.62--0.68 vs placebo 0.00--0.04; $r$ with 13-w miss 0.25--0.32, 52-w 0.24--0.26 (SUBST F5 table; SYN \S5.1)
\item \textbf{CITES:} \cite{guvenen2009,hryshko2012,guvenen2014} [ADD BIB finance cross-sectional volatility ref --- owner choice]
\item \textbf{CAVEATS:} trait lives in short-run swings; lasting-variance heterogeneity weakly identified (0.58--1.20$\times$)
\item \textbf{TRANSITION:} what the model loses without it $\to$ R4.2
\end{skel}

% R4.2 (~120) — A2
\begin{skel}
\item \textbf{JOB:} single most load-bearing forecasting parameter
\item \textbf{CLAIMS:} \Abl{} no volatility trait $\to$ quiet units' intervals too wide, error up sharply
\item \textbf{NUMBERS \& SOURCES:} A2: mean $+3.26\%$; vol\_low RS h1 $+19.43\%$, RC h1 $+11.06\%$; quiet cov90 0.985 (PARS \S3)
\item \textbf{CITES:} --
\item \textbf{CAVEATS:} from parent (G3) unless \texttt{P4-svol} run
\item \textbf{TRANSITION:} does size protect, as for firms? $\to$ R4.3
\end{skel}

% R4.3 (~150) — portfolio test
\begin{skel}
\item \textbf{JOB:} test diversification with size, model-free
\item \textbf{CLAIMS:} \Obs{} on Reddit, neither item count nor per-item karma diversifies; \Abl{} $\beta=0$ costs nothing in forecasts; rank dependence sits in short-run noise ($b_T$)
\item \textbf{NUMBERS \& SOURCES:} $\gamma_N$ 0.065 (RC), 0.078 (RS); $\gamma_E$ 0.042, 0.120; vs 0.50; ranges 140$\times$, 25$\times$ (SUBST F2; MS \S2z-dc \S6, \S2z-dq); A1/P4 $-0.10\%$/$-0.01\%$ (PARS \S3)
\item \textbf{CITES:} \cite{stanley1996,amaral1997,riccaboni2008,sutton2007,hindman2018}
\item \textbf{CAVEATS:} Refused 4: $\beta=0$ = restriction not law (RC recovery-checked 0.13, IG 0.386); no direct firm comparison of raw exponents; FB only 3$\times$ range
\item \textbf{TRANSITION:} why the top turns over fastest $\to$ R4.4
\end{skel}

% R4.4 (~100) — spacing at the head
\begin{skel}
\item \textbf{JOB:} explain head-fastest turnover by curve spacing, not copying
\item \textbf{CLAIMS:} \Mod{} flatter curve near the top $\to$ more crossings; swapping in observed spacing raises head-vs-body turnover; size dependence shifts it little
\item \textbf{NUMBERS \& SOURCES:} $+0.061$ [0.031, 0.091] RS; size 0.01--0.03 (SUBST F2; MS \S2z-dk)
\item \textbf{CITES:} \cite{acerbi2014,bentley2007}; contrast [ADD BIB sun2023]
\item \textbf{CAVEATS:} counterfactual from earlier model (G6); RS only; ``not necessarily copying'' --- no refutation claim
\item \textbf{TRANSITION:} assemble: is every mechanism needed? $\to$ R5
\end{skel}
```

**R5. "Removing any one mechanism breaks either turnover or forecasts"** (650 w; Fig. 3; Table 1)
```latex
% R5.1 (~150) — design of the ablation
\begin{skel}
\item \textbf{JOB:} nested restriction order + pre-specified rules + stratification
\item \textbf{CLAIMS:} \Dev{} 14 arms; nested order 12$\to$11$\to$10$\to$9$\to$8$\to$6 + one-at-a-time; scored on 119 cells (panel $\times$ horizon $\times$ 7 strata by long-run rank + training volatility) + 20-seed collective signatures; rules fixed before runs
\item \textbf{NUMBERS \& SOURCES:} 5 origins $\times$ M = 39; exact [x$_{(2)}$, x$_{(38)}$]; rules (PARS \S2)
\item \textbf{CITES:} [ADD BIB gneiting2007]
\item \textbf{CAVEATS:} development, rolling origin, full-period candidate universes, FB full-era floor
\item \textbf{TRANSITION:} first: the 12$\to$9 step is free $\to$ R5.2
\end{skel}

% R5.2 (~150) — 12 -> 9 free
\begin{skel}
\item \textbf{JOB:} P4 = parent on forecasts and collective structure
\item \textbf{CLAIMS:} \Abl{} three restrictions cost nothing on average; every cell within the rule; collective signatures kept; one stated trade-off
\item \textbf{NUMBERS \& SOURCES:} $-0.01\%$; worst rank $+0.89\%$ (UB $+2.13\%$); worst vol $+0.84\%$; |$\Delta$cov90| $\le$ 0.014; boundaries 0.996--1.024; IG 72/27 vs 76/22; IG r1 0.775 vs 0.392 (PARS \S1, \S3, \S4) [REC]
\item \textbf{CITES:} --
\item \textbf{CAVEATS:} point-estimate rule, not UB rule (G5); long-horizon cell labels (G4); RS boundary 1.004 vs obs 1.116 (all stationary arms miss)
\item \textbf{TRANSITION:} below nine $\to$ R5.3
\end{skel}

% R5.3 (~180) — the cliff
\begin{skel}
\item \textbf{JOB:} show the 9$\to$8 and 8$\to$6 failures, and why averages mislead
\item \textbf{CLAIMS:} \Abl{} one shared rank slope removed $\to$ Reddit rank-1 churn 6$\times$ too high, departures halve, outer/volatile forecasts fail; absence removed $\to$ IG returners vanish; aggregates look fine
\item \textbf{NUMBERS \& SOURCES:} P5: RC r1 0.000$\to$0.179 (obs 0.028), RS r1 0.254 (0.057), RC dep 0.0069 (0.0159), RS dep 0.0050 (0.0123), RC h52 vol\_hi $+3.21\%$, IG outer cov90 0.849, mean $-0.03\%$; P6: IG returning 26.5\%$\to$0, IG dep 0.0594 (0.1382) (PARS \S1, \S4)
\item \textbf{CITES:} --
\item \textbf{CAVEATS:} G3: state ablation base for each arm; Fig 3A shows all cells (no selection)
\item \textbf{TRANSITION:} is the skill in tables or in the equations? $\to$ R5.4
\end{skel}

% R5.4 (~100) — C2
\begin{skel}
\item \textbf{JOB:} analytical twin: forecasting from the SDE alone; what refinement buys
\item \textbf{CLAIMS:} \Abl{} closed-form drift + Gaussian innovations: forecasts as good; long-run Reddit departures too low
\item \textbf{NUMBERS \& SOURCES:} C2 $-0.19\%$, 119/119; RS h52 head $-5.14\%$; RC dep 0.0074 vs P4 0.0127 vs obs 0.0159; RS 0.0099 vs 0.0123 (PARS \S1, \S4) [REC]
\item \textbf{CITES:} \cite{fernholz2002,banner2005}
\item \textbf{CAVEATS:} no Gate v1 yet for C2 (G2)
\item \textbf{TRANSITION:} external yardsticks $\to$ R5.5
\end{skel}

% R5.5 (~70) — baselines + forecasting boundary
\begin{skel}
\item \textbf{JOB:} anchor against simple baselines; state that spread beats direction
\item \textbf{CLAIMS:} \Dev{} parent beats rank-bin climatology on every cell, EWMA on most; intervals calibrated; direction beyond a month mostly reversion
\item \textbf{NUMBERS \& SOURCES:} 17/17 logR CRPS + fair head Brier; Kalman MAE 15--16/17 vs EWMA; cov90 0.88--0.91 FB/IG/RC, 0.92--0.94 RS (SYN \S4.3); Gate v1 table (Table 1); S1 SE 0.010--0.020 (R10A \S2)
\item \textbf{CITES:} \cite{martin2016,dietze2018}
\item \textbf{CAVEATS:} measured on M0\_R6, not P4 (Refused 7); RS cov90 over-cover = location bias from secular head shift (SYN \S5.9)
\item \textbf{TRANSITION:} the benchmark's other job: where it fails $\to$ R6
\end{skel}
```

**R6. "Against this benchmark, Reddit's declines persist and its leaders lose share"** (650 w; Fig. 4)
```latex
% R6.1 (~170) — the hook and D
\begin{skel}
\item \textbf{JOB:} the cleanest departure from homogeneous growth
\item \textbf{CLAIMS:} \Obs{} Reddit: largest declines continue, largest gains fade; positive every origin; robust; \Mod{} homogeneous model gives D $\le$ 0; \Obs{} FB same dates: no drift, extra reversion; IG opposite sign
\item \textbf{NUMBERS \& SOURCES:} D RC $+0.132$ [+0.08, +0.19], RS $+0.222$ [+0.15, +0.28]; FB $+0.031$; IG $-0.087$; 6/6 origins; FB $z\approx-5$ (SUBST F3; MS \S2z-dx, \S2z-dy)
\item \textbf{CITES:} \cite{carhart1997,fik2013,gllm2016}
\item \textbf{CAVEATS:} pick one CI convention (see \S0); 2020/July-2021 excluded separately, not jointly; IG T = 52 $\to$ drift unidentified (Refused 5)
\item \textbf{TRANSITION:} where in activity it lives $\to$ R6.2
\end{skel}

% R6.2 (~150) — N/E split + retention test
\begin{skel}
\item \textbf{JOB:} localize asymmetry; zero-parameter test
\item \textbf{CLAIMS:} \Obs{} log activity = log items + log activity per item; Reddit lasting change and most of D in item volume; Meta in per-item reach; volume-driven gains retain better on Reddit only
\item \textbf{NUMBERS \& SOURCES:} D$_N$ 72\% RC (+0.095), 64\% RS (+0.143); N share of lasting var 76.6/64.6\%; E 73.7/62.6\% FB/IG; Meta m12 92--100\%+ in E; partial r +0.080/+0.073 vs 0.023; FB +0.008, IG +0.021 (R10A \S2 S3; SUBST F3) [REC]
\item \textbf{CITES:} \cite{teblunthuis2022,teblunthuis2025,kairam2012,cunha2019}
\item \textbf{CAVEATS:} two platform families $\to$ ``single producer vs many contributors'' = hypothesis (Refused 5); no causal migration claim
\item \textbf{TRANSITION:} can one more mechanism produce it? $\to$ R6.3
\end{skel}

% R6.3 (~120) — Common-S3
\begin{skel}
\item \textbf{JOB:} one step beyond the benchmark, with limits in same paragraph
\item \textbf{CLAIMS:} \Mod{} persistent drift + fading boosts, fitted without D, reproduce most of Reddit's asymmetry and head share-shift direction; no hidden decline state needed
\item \textbf{NUMBERS \& SOURCES:} D +0.149 vs +0.132, +0.163 vs +0.222; $\rho$ +0.104/+0.088 vs +0.145/+0.155; RS 52-w share-shift corr +0.81 vs $-0.44$; leverage 0.89 vs 1.11--1.13; permutation null explains 100\% of decline runs (SYN \S4.2--4.3, \S5.7; MS \S2z-dy, \S2z-ea)
\item \textbf{CITES:} \cite{gllm2016,guvenen2021}
\item \textbf{CAVEATS:} 14--15 parameters; hl$_d$ = 52 w fixed; leading candidate, not the explanation
\item \textbf{TRANSITION:} the second departure is at the very top $\to$ R6.4
\end{skel}

% R6.4 (~210) — rank is not concentration
\begin{skel}
\item \textbf{JOB:} model-free: holding \#1 $\ne$ holding share; then the stationary test
\item \textbf{CLAIMS:} \Obs{} two \#1s held rank 4 years while share halved or worse; \Obs{} FB mirror: top-54 churn, share flat; \Mod{} stationary model: re-selected head share should hold (newcomers replace $\approx$100\%); observed far below band; \Obs{} drop entirely in item volume while per-item karma rose
\item \textbf{NUMBERS \& SOURCES:} AskReddit 209/213, 11.3$\to$4.9\%; memes 196/212, 7.0$\to$1.8\%; FB 23.9/22.2/22.9\%; RS 50.2$\to$34.0\% vs 56.6 [49.0, 64.2]; newcomers 36\% RS, 46\% RC; RC 61.0$\to$49.7 vs 58.5 [55.5, 61.8]; item share 22.4$\to$8.7\%; rel.\ karma 2.25$\to$3.92$\times$ (SUBST F4; MS \S2z-dj, \S2z-dk)
\item \textbf{CITES:} \cite{gomez2023,webster2012,hindman2009}
\item \textbf{CAVEATS:} no migration claim; no redesign causation (X1 FAIL, MS \S2z-da); fixed-cohort share loss is automatic (Refused 6); top-10 losers = 66\% of drop
\item \textbf{TRANSITION:} $\to$ Discussion
\end{skel}
```

### Discussion (900 words; 5 paragraphs; ends on outlook)
```latex
% D1 (~200) — what was learned
\begin{skel}
\item \textbf{JOB:} restate result as a statement about attention, not the model
\item \textbf{CLAIMS:} turnover = overtaking under heavy-tailed lasting change; forecasts = the quiet majority + unit volatility; one minimal model carries both levels; homogeneous growth with realistic spacing explains more than platform scholarship credits
\item \textbf{NUMBERS \& SOURCES:} none new
\item \textbf{CITES:} \cite{hindman2018,iniguez2022,mallmin2026}
\item \textbf{CAVEATS:} ``on four development panels''
\item \textbf{TRANSITION:} relation to macro theory $\to$ D2
\end{skel}

% D2 (~200) — relation to random-growth theory
\begin{skel}
\item \textbf{JOB:} position against Gabaix/GLLM/Fernholz, firms, ecology, academia
\item \textbf{CLAIMS:} like GLLM, homogeneous growth moves concentration too slowly; unlike firms, size buys little protection; unlike academic ranks (lock-in), the top churns fastest; heterogeneity here = volatility, not growth rate
\item \textbf{NUMBERS \& SOURCES:} pointer to R4, R6
\item \textbf{CITES:} \cite{gllm2016,gabaix2009,luttmer2011,sterk2021,mallmin2026,kalyuzhny2015} [ADD BIB sun2023, gelastopoulos2025]
\item \textbf{CAVEATS:} no novelty claim; name the lineage (ch.~5) neutrally; correct the 2018 reading of size dependence (total traffic vs lasting change) under \texttt{\textbackslash iffinal}
\item \textbf{TRANSITION:} implications for platform claims $\to$ D3
\end{skel}

% D3 (~180) — uses
\begin{skel}
\item \textbf{JOB:} practical stakes: measurement of entrenchment and concentration
\item \textbf{CLAIMS:} judge ``entrenchment'' against random-growth benchmark; report share, not rank tenure; forecast intervals usable, direction not; cheap inputs (a ranked weekly panel)
\item \textbf{NUMBERS \& SOURCES:} AskReddit example by pointer
\item \textbf{CITES:} \cite{yang2020,lorenzspreen2019,huszar2022,hagar2022}
\item \textbf{CAVEATS:} no policy prescription; no welfare claim
\item \textbf{TRANSITION:} limits $\to$ D4
\end{skel}

% D4 (~200) — limits (named, then not ending here)
\begin{skel}
\item \textbf{JOB:} separate claim from caveat sentences; enumerate limits
\item \textbf{CLAIMS:} development evaluation only; observed curve as input; conventions fixed ($\lambda_J$); jumps vs year-long surges unresolved; two platform families; IG censoring + 52 w; activity $\ne$ views; P4 IG rank-1 churn too high
\item \textbf{NUMBERS \& SOURCES:} IG r1 0.775 vs 0.392 (PARS \S4)
\item \textbf{CITES:} \cite{gaffney2018,lazer2014,lucas1976}
\item \textbf{CAVEATS:} keep Refused 1--7 consistent
\item \textbf{TRANSITION:} what untouched data will show $\to$ D5
\end{skel}

% D5 (~120) — outlook (MODULAR SLOT)
\begin{skel}
\item \textbf{JOB:} close forward; platform-agnostic; slot to swap when held-out results exist
\item \textbf{CLAIMS:} the model's nine numbers are measurable on any ranked weekly panel; three tests: does the 9-parameter model transfer; do single-producer platforms keep lasting change in reach (YouTube; FB Groups vs Pages); does Reddit's head keep compressing
\item \textbf{NUMBERS \& SOURCES:} none
\item \textbf{CITES:} [protocol, if adopted]
\item \textbf{CAVEATS:} no held-out numbers; ``registered'' only if owner adopts protocol
\item \textbf{TRANSITION:} end
\end{skel}
```

### Materials and Methods (850 words)
```latex
% M1 Data (~200) — per-platform template paragraph (drop-in)
\begin{skel}
\item \textbf{JOB:} unit / measure / K / T / universe / floor / caveat, per panel, same order
\item \textbf{CLAIMS:} FB Era A pages, CrowdTangle interactions, K = 3,500, 86 w, Spec-B daily floor, cut-down file; IG \S2z-c censoring apparatus, K = 10,000, 52 w; RC comment karma K = 12,500, 213 w; RS submission karma K = 5,000, 212 w; universe 4K, absence-penalized
\item \textbf{NUMBERS \& SOURCES:} macros; SI Table S1
\item \textbf{CITES:} \cite{crowdtangle,baumgartner2020,gaffney2018}
\item \textbf{CAVEATS:} no raw IG; FB names withheld (Page IDs in deposit only)
\item \textbf{TRANSITION:} $\to$ M2
\end{skel}

% M2 Long-run rank, blocks, strata (~100)
\begin{skel}
\item \textbf{JOB:} why long-run (permanent) rank, not current rank
\item \textbf{CLAIMS:} current rank selects on noise; strata head $\le$K/16, mid, outer; volatility terciles from training
\item \textbf{NUMBERS \& SOURCES:} SYN \S1.2
\item \textbf{CITES:} \cite{working1960,brown1992}
\item \textbf{CAVEATS:} full-period candidate universes in development (leak risk named)
\item \textbf{TRANSITION:} $\to$ M3
\end{skel}

% M3 Estimation (~170)
\begin{skel}
\item \textbf{JOB:} each scalar's moment in one line; conventions; inputs
\item \textbf{CLAIMS:} variogram by band $\to$ $\sigma_L$, $\phi$, $a_\xi$, $a_{\rm obs}$, $b_T$ (shared WLS slope); lasting-variance gap $\to$ $c_J$; split-half $\to$ $s_{\rm vol}$; logit WLS $\to$ $a_{\rm abs}$, $b_{\rm abs}$; drift closed form + refinement; starting curve by deconvolution
\item \textbf{NUMBERS \& SOURCES:} SYN \S2.2; PARS \S2
\item \textbf{CITES:} \cite{abowd1989,gourieroux1993}
\item \textbf{CAVEATS:} ``no parameter tuned to a score''; planted-recovery for P4 [TO RUN] or cite parent's
\item \textbf{TRANSITION:} $\to$ M4
\end{skel}

% M4 Simulation + forecasting (~120)
\begin{skel}
\item \textbf{JOB:} collective structure (20 seeds) + individual forecasts (filter, ensemble)
\item \textbf{CLAIMS:} 20 paired seeds, medians + 5--95\%; two-state Kalman + volatility posterior; 39-member ensembles; calendar-aligned
\item \textbf{NUMBERS \& SOURCES:} SYN \S2.3, \S3
\item \textbf{CITES:} [ADD BIB durbin2012]
\item \textbf{CAVEATS:} --
\item \textbf{TRANSITION:} $\to$ M5
\end{skel}

% M5 Evaluation + rules (~140)
\begin{skel}
\item \textbf{JOB:} rolling origin, scores, the pre-specified rules, gate
\item \textbf{CLAIMS:} 5 prefix-trained origins; CRPS, exact 90\% interval, MAE, Brier; noninferiority rule (point $\le$+2\%, |$\Delta$cov90| $\le$0.02, collective kept); stricter UB rule reported; Gate v1 = frozen displacement moments, 5 origins $\times$ 20 reps; every gate run logged
\item \textbf{NUMBERS \& SOURCES:} PARS \S2; R10A S1; GATE\_LEDGER
\item \textbf{CITES:} [ADD BIB gneiting2007]
\item \textbf{CAVEATS:} development, not confirmation; label ``post hoc'' for any analysis chosen after seeing results (Cramer pattern)
\item \textbf{TRANSITION:} $\to$ M6
\end{skel}

% M6 AI use, figures, authorship (~70) --- MANDATORY
\begin{skel}
\item \textbf{JOB:} PNAS AI disclosure in Methods
\item \textbf{CLAIMS:} name tools + versions: Claude Opus 5.5 (Claude Code), Codex gpt-6-astra (Astra 6.2), Gemini [VERIFY exact version], others used for review; roles (code, analysis, review); figures rendered by deterministic matplotlib code from deposited outputs, no generative image tool; all text written by the author; author accountable, all outputs checked
\item \textbf{NUMBERS \& SOURCES:} MEMO\_PNAS\_POLICY \S3
\item \textbf{CITES:} --
\item \textbf{CAVEATS:} singular ``author''; no AI as author
\item \textbf{TRANSITION:} $\to$ M7
\end{skel}

% M7 Data + code availability (~50)
\begin{skel}
\item \textbf{JOB:} deposit statement
\item \textbf{CLAIMS:} code (public repo, commit); derived panels and per-unit outputs where licence allows; FB: aggregates + Page IDs only; Reddit: community names allowed; IG: apparatus outputs
\item \textbf{NUMBERS \& SOURCES:} --
\item \textbf{CITES:} \cite{crowdtangle,baumgartner2020}
\item \textbf{CAVEATS:} [VERIFY CrowdTangle and Reddit archive licence terms]
\item \textbf{TRANSITION:} end
\end{skel}
```

### Template preamble additions (for `paper/pnas_main_9sc.tex`)
Reuse the `\FirstPageBreak` sidebar fix from `paper/pnas_draft.tex:18-50` verbatim. Add:

```latex
\usepackage{enumitem}\usepackage{environ}
\newif\ifskel \skeltrue          % \skelfalse hides every scaffold
\definecolor{skelgray}{gray}{0.45}
\ifskel
  \newenvironment{skel}{\par\smallskip\sffamily\footnotesize\color{skelgray}%
    \begin{itemize}[nosep,leftmargin=1.4em,label=\textcolor{skelgray}{\textbullet}]}%
    {\end{itemize}\par\smallskip}
\else
  \NewEnviron{skel}{}            % swallow contents
\fi
\newcommand{\Obs}{\textbf{[Observed]}}\newcommand{\Mod}{\textbf{[Model-based]}}
\newcommand{\Abl}{\textbf{[Ablation]}}\newcommand{\Dev}{\textbf{[Development]}}
\newcommand{\blank}{\rule[-0.2ex]{2.5em}{0.4pt}}
\input{keynumbers_9sc}           % shared with SI
```

### KEY NUMBERS registry (`paper/keynumbers_9sc.tex`; naming `\<Quantity><Panel>`, panels FB IG RC RS + reserved YT WP RB)
Each line carries `% source` and `% tier=dev`.
```latex
% panels
\newcommand{\TFB}{86}\newcommand{\KFB}{3{,}500}\newcommand{\TIG}{52}\newcommand{\KIG}{10{,}000}
\newcommand{\TRC}{213}\newcommand{\KRC}{12{,}500}\newcommand{\TRS}{212}\newcommand{\KRS}{5{,}000}
% exits (SUBST table)
\newcommand{\ExitImmFB}{95.7}\newcommand{\ExitRetFB}{3.7}\newcommand{\ExitImmIG}{76.2}\newcommand{\ExitRetIG}{21.8}
\newcommand{\ExitImmRC}{98.9}\newcommand{\ExitImmRS}{99.2}
\newcommand{\DepFB}{0.0331}\newcommand{\DepIG}{0.1382}\newcommand{\DepRC}{0.0159}\newcommand{\DepRS}{0.0123}
\newcommand{\CrossRatio}{0.94}\newcommand{\CrossRatioCI}{[0.86, 1.04]}\newcommand{\CrossRankJump}{1.56}
% tails (SUBST F1)
\newcommand{\TailFiftyTwoRS}{2.34}\newcommand{\TailFiftyTwoFB}{1.58}\newcommand{\TailFiftyTwoRC}{1.98}
\newcommand{\TailTwentySixIG}{1.71}\newcommand{\TailSmooth}{1.11--1.13}
\newcommand{\TrackAShortfall}{29--68}
% volatility trait (SUBST F5 table)
\newcommand{\VolRatioRange}{2.85--3.85}\newcommand{\SplitHalfRange}{0.62--0.68}\newcommand{\PlaceboRange}{0.00--0.04}
% size (SUBST F2)
\newcommand{\GammaNRC}{0.065}\newcommand{\GammaNRS}{0.078}\newcommand{\GammaERC}{0.042}\newcommand{\GammaERS}{0.120}
\newcommand{\SpacingEffect}{+0.061}\newcommand{\SpacingCI}{[0.031, 0.091]}
% ablation (PARS §3–4) [REC]
\newcommand{\NCells}{119}\newcommand{\PFourMean}{-0.01}\newcommand{\PFourWorstRank}{+0.89}\newcommand{\PFourWorstRankUB}{+2.13}
\newcommand{\PFourMaxCov}{0.014}\newcommand{\CTwoMean}{-0.19}\newcommand{\ATwoMean}{+3.26}\newcommand{\ATwoQuiet}{+19.43}
\newcommand{\AThreeHead}{+6.81}\newcommand{\AThreeHeadUB}{+11.71}\newcommand{\AThreeHeadCov}{0.854}
\newcommand{\PFiveROneRC}{0.179}\newcommand{\PFiveROneRS}{0.254}\newcommand{\PFiveDepRC}{0.0069}\newcommand{\PFiveDepRS}{0.0050}
\newcommand{\PSixRetIG}{0.0}\newcommand{\PFourROneIG}{0.775}\newcommand{\EmpROneIG}{0.392}
\newcommand{\CTwoDepRC}{0.0074}\newcommand{\PFourDepRC}{0.0127}
% gate (SYN §4.1; GATE_LEDGER)
\newcommand{\GateRSixFB}{0.089}\newcommand{\GateRSixIG}{0.306}\newcommand{\GateRSixRC}{0.113}\newcommand{\GateRSixRS}{0.178}
\newcommand{\GateSE}{0.010--0.020}
% asymmetry (SUBST F3; R10A S3)
\newcommand{\DRC}{+0.132}\newcommand{\DRS}{+0.222}\newcommand{\DFB}{+0.031}\newcommand{\DIG}{-0.087}
\newcommand{\DNShareRC}{72}\newcommand{\DNShareRS}{64}\newcommand{\RetainRC}{+0.080}\newcommand{\RetainRS}{+0.073}\newcommand{\RetainShuffle}{+0.023}
\newcommand{\SThreeDRC}{+0.149}\newcommand{\SThreeDRS}{+0.163}
% head (SUBST F4)
\newcommand{\AskTenure}{209/213}\newcommand{\AskShare}{11.3\%$\to$4.9\%}\newcommand{\MemesTenure}{196/212}\newcommand{\MemesShare}{7.0\%$\to$1.8\%}
\newcommand{\HeadShareRS}{50.2\%$\to$34.0\%}\newcommand{\HeadBandRS}{[49.0\%, 64.2\%]}\newcommand{\NewcomerRS}{36}
\newcommand{\ItemShareRS}{22.4\%$\to$8.7\%}\newcommand{\RelKarmaRS}{2.25$\times\to$3.92$\times$}
```

---

## 7. Companion SI blueprint (`paper/pnas_si_template_9sc.tex`)

### 7.1 Routing table

| Content | Main | SI |
|---|---|---|
| Model in words + Eqs 1–5 | ✔ R2 | full spec §S3 |
| Parameter ledger (free / fixed / input / non-parametric) | 1 sentence R2.2 + M3 | Table S2 |
| Fitted parameter atlas (P4, M0, C2 × 4 panels) | — | Table S4 (from `parsimony_g1_results.json` `params`) |
| Ablation pooled | Table 1, Fig. 3 | all 14 arms × 119 cells: Table S8; Goal 1 with bands: Table S9 |
| Tail ratios, Track A | Fig. 2A–B | §S8 |
| Volatility trait | Fig. 2C | §S9 |
| γ, β, spacing counterfactual | Fig. 2D, R4.4 | §S10 |
| Crossing ratio, exit mix, rank-jump rivals | R1.3 | §S11 |
| D, hook, robustness | Fig. 4A | §S12 |
| N/E, retention | Fig. 4B | §S13 |
| Common-S3 | R6.3 | §S14 |
| Head concentration | Fig. 4C–D | §S15 |
| Classic rival atlas (Suite B) | 1 clause | §S16 |
| Closer variance fits forecast worse (R9-B/D/E) | 1 Discussion clause | §S17 |
| Failed extensions (R10A S2, S4, S5) | — | §S18 |
| Exposure + AI detail | M6 | §S19 |

### 7.2 SI sections (`\skel` outlines; compact form — same six bullets per subsection when drafted)
```latex
\section{Data and panels} % S1 — per-platform subsections with an identical template (drop-in)
\begin{skel}
\item \textbf{JOB:} registry + per-panel template (source, unit, measure, era, K, T, universe, floor, gaps)
\item \textbf{CLAIMS:} Table S1 registry with Tier column (Development / Held-out reserved)
\item \textbf{NUMBERS \& SOURCES:} MS \S2z-c (IG), Era A + Spec-B (MS \S2z-e), cut-down FB file rule; EXPOSURE\_LEDGER status
\item \textbf{CITES:} \cite{crowdtangle,baumgartner2020,gaffney2018,veselovsky2023}
\item \textbf{CAVEATS:} archive-boundary audit (MS \S2z-dq); no sealed values
\item \textbf{TRANSITION:} $\to$ S2
\end{skel}
\section{Long-run rank, universes, blocks, strata} % S2
\begin{skel}
\item \textbf{JOB:} definitions; absence-penalized membership; strata
\item \textbf{CLAIMS:} why current rank biases growth estimates (planted demo, short)
\item \textbf{NUMBERS \& SOURCES:} MS \S1 (entity-home binding); band-alignment fix
\item \textbf{CITES:} \cite{working1960,brown1992}
\item \textbf{CAVEATS:} full-period universe in development
\item \textbf{TRANSITION:} $\to$ S3
\end{skel}
\section{Model specification} % S3 — full equations, caps, conventions; Table S2 ledger; Table S3 mechanism map (from §3.3)
\section{Estimation by moments} % S4 — each estimator; recovery tests [P4: TO RUN]; jump-gap; split-half; drift refinement; deconvolution
\section{Filtering and forecasting} % S5 — 2-state Kalman; volatility posterior; ensemble; calendar alignment
\section{Evaluation design} % S6 — origins, cohort, strata, exact interval (Gaussian oracle cov90 0.8985), CRPS, Brier, rules, Gate v1 + S1 noise floor
\section{Full ablation results} % S7 — Table S8 (14+ arms × 119), Table S9 (Goal 1, median [q05,q95], 20 seeds), long-horizon table; G3 arms
\section{Heavy-tailed lasting change} % S8 — tail table by h; Track A; identification limit (jumps vs year-long surges)
\section{Volatility as a trait} % S9 — split-half, placebo, miss-size correlations; A2 by stratum
\section{Size, diversification, and spacing} % S10 — gamma_N, gamma_E, beta estimators and bias (MS §2z-dj R7, §2z-dq); spacing counterfactual (§2z-dk); turnover by depth with n
\section{Crossing balance and exits} % S11 — ratio, estimator, rank-jump and local-swap rivals; immediate vs returning
\section{Persistence and asymmetry} % S12 — gapped rho, D, hook; 6 origins; cluster bootstrap; collapse exclusion; 2020 and July 2021; matched-date FB; permutation null
\section{Item volume and per-item reach} % S13 — exact additive split; m12; retention test vs shuffles; failed 3-param observation equation
\section{The asymmetry comparator} % S14 — S3 equations; cumulant moments; drift from gapped covariance; results; limits (leverage, IG)
\section{Rank tenure and head concentration} % S15 — named \#1s; re-selected shares; newcomer replacement; identity; losers (66\%)
\section{Classic rival models} % S16 — Suite B table verbatim from SUBST (neutral copying, rank jumps, Zipf firms, observed-curve Gibrat, symmetric heterogeneous growth); untested item-level models listed
\section{Closer variance fits that forecast worse} % S17 — R9-B/D/E table (SUBST F5)
\section{Extensions that failed} % S18 — R10A S2 (P2 joint surface), S4 (shock memory), S5/S5B (jump filter); S1 noise floor
\section{Reproducibility, exposure, and AI use} % S19 — commits, scripts, ledger excerpt, model versions
```
Each `%` one-liner above becomes a six-bullet `\skel` block with the same fields. Sources for each are given in the comment and in §6.

### 7.3 SI manifest
- **Tables:**
  - S1 registry
  - S2 parameter ledger
  - S3 mechanism map
  - S4 parameter atlas
  - S5 estimator moments
  - S6 evaluation cells
  - S7 rules
  - S8 full Goal-2 ablation
  - S9 Goal-1 with bands
  - S10 tails
  - S11 trait
  - S12 γ/β
  - S13 asymmetry robustness
  - S14 N/E
  - S15 S3 fit
  - S16 head shares
  - S17 rival atlas
  - S18 R9 variants
  - S19 failed screens
- **Figures:**
  - S1 per-panel curves by block
  - S2 variograms with fit
  - S3 Track A vs P4 exits
  - S4 trait by stratum
  - S5 spacing counterfactual
  - S6 hook by origin
  - S7 S3 hook
  - S8 named head trajectories
  - S9 per-cell ablation by panel
  - S10 PIT/coverage
  - S11 relaxation residuals

---

## 8. Top five board or referee objections and where each is answered

| # | Objection | Pre-emption (exact location) |
|---|---|---|
| 1 | **"Nine parameters" is cosmetic: drift refinement, a 4,096-point innovation pool, the observed curve, a noise floor and fixed conventions do the work.** | R2.2 CAVEATS lists them; Methods M3; SI Table S2 ledger (free / fixed / input / non-parametric); **Table 1 C2 row** (zero tables, forecasts −0.19%); Fig. 3A includes A5/A6/C1/C2 rows; R2.3 says that the curve is an input and names the real tests. |
| 2 | **Development data only; P4 picked after seeing 119 cells; no gate run.** | Rules pre-specified (M5; PARS §2) and **both** reported (G5); Table 1 Gate v1 "[pending]" until a logged run (G2); S1 noise floor in R5.5; "describe" in title; "development" tag on every Results claim; D5 outlook names the untouched-panel tests; record entries G1 before submission. |
| 3 | **Minimality not shown; the cliff lives in hand-picked strata (P5 mean −0.03%).** | Fig. 3A shows **all** 119 cells for every arm (no selection); Fig. 3B collective signatures with 20-seed bands; stratification by long-run rank pre-specified (council memos); **run G3 arms** so every removal starts from 9; state each arm's base in Table 1. |
| 4 | **Random growth on a rank–size curve is old (Gabaix, Fernholz, the 2018 chapter); fitting the curve is automatic.** | I2–I3 positioning; R2.3 states the curve is an input (Refused 1); contribution = joint collective + individual test + ablation + benchmark departures; D2 relates to GLLM, firms, ecology (`mallmin2026`) and academia (`sun2023`); no priority words. |
| 5 | **Platform-family confound and measurement: Meta vs Reddit = producer structure? IG censored and opposite sign; interactions ≠ attention.** | R6.2 frames producer structure as a **hypothesis**, with FB Groups vs Pages and YouTube named in D5; IG D = −0.087 in Fig. 4A and R6.1; IG modelled only through the §2z-c apparatus (M1); "activity" defined (I1, M1); SI §S1 per-panel caveats; P4's IG rank-1 miss in Table 1 and D4. |

Runner-up: "Reddit archive gaps / COVID / July 2021 drive the asymmetry". Answered in SI §S12: excluding 2020 and excluding July 2021 are each run separately; the joint exclusion is reserved for the bridge. `gaffney2018` is cited in M1.

---

## Verification (when the owner approves drafting)
1. Close the record gaps G1–G6:
   - append the MODEL_STATUS entries;
   - run P4/C2 Gate v1 on development data and log it in GATE_LEDGER;
   - run the G3 arms;
   - recompute the G6 nulls against P4 or relabel them.
2. Build `paper/pnas_main_9sc.tex`, `paper/pnas_si_template_9sc.tex` and `paper/keynumbers_9sc.tex`. Compile with `\skeltrue` and with `\skelfalse` (`pdflatex`, `bibtex`, `pdflatex` ×2) and confirm the first-page sidebar renders.
3. `grep` the main and SI for bare digits outside macros, tables and equations: every number must be a macro.
4. Cross-check every macro against its source line. Re-cite it to the new MODEL_STATUS section.
5. Add the BibTeX entries: `sun2023`, `gelastopoulos2025`, `peng2022`, `gneiting2007`, `durbin2012`, `juul2021`. Verify the `hindman2018` chapter pages.
6. Have the owner approve the title, headings, classification and the P4-as-headline framing (owner-gated claim language).
