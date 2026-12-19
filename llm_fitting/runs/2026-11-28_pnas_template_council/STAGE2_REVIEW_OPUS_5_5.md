# Stage 2 cross-review: PNAS 9-scalar template council (reviewer: Opus 5.5)

**Context.** This is the Stage 2 deliverable asked for in `llm_fitting/runs/2026-11-28_pnas_template_council/STAGE2_PROMPT.md`: a head-to-head critique of the three blind Stage 1 drafts (A, B, C) and a consensus blueprint for the final arbiter, who will build `paper/pnas_template_9sc.tex`, `paper/pnas_si_template_9sc.tex` and `TEMPLATE_SYNTHESIS_MEMO.md`. The review was read-only. I did not edit any repository file. I did not open `ANONYMIZATION_KEY.md`, any `STAGE1_*.md`, any sealed path or any data file. I checked the drafts' claims against `PARSIMONY_ABLATION_REPORT.md` §§1–6, `SUBSTANTIVE_INSIGHTS…` (refused claims 1–7), `SYNTHESIS…` §4.1, the tail of `MODEL_STATUS.md`, `GATE_LEDGER.md`, `paper/pnas-new.cls`, `paper/pnas_draft.tex`, `paper/references.bib` and `common_rankdiff.py:1480–1500`.

**Output file.** `STAGE2_REVIEW_OPUS_5_5.md` sits empty in the council folder. The Stage 2 mandate is read-only, so I have left it alone. If the orchestrator wants this text there, copying the file is the only write.

---

## 0. Three findings that override everything else

1. **The LaTeX trap in all three drafts. `skel` cannot go inside `\begin{abstract}`.** `pnas-new.cls:440` defines `\long\def\abstract#1\end#2{…}`. The abstract is a delimited macro that stops at the first `\end` token it meets. In every draft the abstract contains `\begin{skel}\item…\end{skel}`, so the scan stops at `\end{skel}`, `#2`≠`abstract`, and the class prints "BADLY FORMED ABSTRACT". This holds for A's `+b`, B's `environ` and C's `comment` alike. The fix is in §3.6.
2. **The opening hook conflicts with a recorded owner framing.** `pnas_draft.tex:63–64` records the owner's decision of 2026-10-21: "a general paper on the dynamics of attention on digital platforms, Facebook pages central, not a Reddit paper; YouTube and Wikipedia to come." Draft A opens on `r/AskReddit`, and A's and B's Significance anchors are AskReddit. The council should not reopen this decision silently.
3. **None of the drafts may present the record as complete.** MODEL_STATUS ends at §2z-eb (Round 9). Round 10A/10B (P4, C2, the 14 arms, Screen S3) has no canonical entry, and GATE_LEDGER has no P4 or C2 row. Only B's G1 says this plainly. Every P4/C2 number in the template has to carry a *report-only* status until that entry exists (§2.6).

---

## 1. Head-to-head evaluation

### Draft A

**KEEP**
- The most honest claim language of the three: "smallest jointly adequate specification **on the tested path**", "Formal strict promotion remains unearned", and "Direct baseline results belong to R6".
- The **keyed KEY-NUMBERS registry**, with fields for panel, tier, suite, arm, estimand, horizon, stratum, interval_type, lower/upper and source_section. Its rule is right: a point estimate, a sim median, a sim band, an empirical CI and a paired UB each get distinct keys. This is the only design that stops CI-convention mixing by construction.
- **Eq. 1 with explicit timing:** update L, recompute the latent rank, then ξ and X. `O=0` masks a week and keeps the identity. A also writes $B\sim\mathrm{Bern}(0.02)$ explicitly.
- **Eq. 3 defined exactly:** the same bottom and top deciles of total *x* and the same denominators. This is the only version under which $D=D_N+D_E$ is an identity rather than an approximation.
- **Fig. 1D departure-composition bars** (visible below K / absent-then-returning / unresolved).
- **Fig. 4D product identity** (post share × relative karma per post).
- **Table 1's "diagnostic consequence" column**, which pairs each forecast summary with the collective or stratum consequence.
- **The SI8 "future-panel interface" idea**, and the rule that confirmation gets a separate column group so it can never silently move a development maximum.
- **The `+b` skel implementation** (it suppresses the body as well as the markers). This is the right mechanism outside the abstract.

**CUT / FIX**
- **The opening on AskReddit** (finding 0.2). Move the rank≠share case to Results 5 / Fig. 4, where A itself returns to it.
- **The title:** "A common model of…" is a noun phrase and leaks the internal label "Common". PNAS titles state findings.
- **4,000 words, with Methods at 710, is too tight** for the caveat density A's own skels demand. R3b asks for about 15 numbers in 175 words, which no human can write readably.
- **Fig. 2 is overcrowded:** four estimand types (variance ratio, turnover-by-depth plus inset, volatility ratios plus placebo, selected ablation contrasts). Its panel D "selected contrasts" invites the cherry-picking objection that B pre-empts.
- **Table 1 has no "removed from" (base) column.** A2 and A3 sit directly under P4 and P5 and will be read as ablations of P4.
- **Table 1 has no strict-rule verdict column.** P4's +2.13% UB appears only in prose.
- **The editor names** (Watts, Raftery, Hastings, Xie) belong in the memo, not near the template.

**Factual / epistemic audit**
- **Gate baseline label.** A says "historical mobility 0.147/0.869/0.158/0.165". GATE_LEDGER and SYNTHESIS §4.1 call that row **persistence**. SUBSTANTIVE refused claim 7 also says "historical mobility", so the sources themselves disagree. Pick the ledger name.
- **"P4/P6 IG returning share 26.5%/0%" mixes bases.** P6 removes absence from **P5**, and P5's IG returning share is 35% (64/35, PARSIMONY §4). All three drafts repeat "26.5%→0%". Quote P5→P6 (35%→0%), or say "P4 26.5%, P6 0%" without the arrow.
- **SI S2 normalizes $v_i=u_i/\bar u$.** The simulator draws $v_i=\exp(-\tfrac12 s_{\rm vol}^2+s_{\rm vol}C_{-2.5,2.5}(Z))$ with no sample-mean normalization (`common_rankdiff.py:1480–1484`). Check the estimation side before printing either form.
- **The AI roster** (Opus 5.5, gpt-6-astra, Fable 5.1, GPT-6 Pro, Astra 6.2, Fable 5.2) is unverified. A correctly flags it as "reconcile against execution records".
- **No AI-prose creep in the skels.** A is clean.

### Draft B

**KEEP**
- **§0 G1–G6, the best epistemic work in the council:**
  - G1, the missing record entry;
  - G2, the P4/C2 Gate v1 cells are unmeasured;
  - G3, A2/A3 were ablated from the 12-sc parent and P6 from P5;
  - G4, the "panel" numbers are long-horizon cells;
  - G5, P4 passes the point rule but not the UB rule;
  - G6, several nulls are the 12-sc parent.

  I verified G3, G4 and G5 against PARSIMONY §3–4. All three are correct.
- **The mechanism ↔ independent fact ↔ ablation ↔ what breaks map (§3.3).** This makes the five findings and the nine scalars one story, and it should be the paper's backbone (SI Table S3).
- **The terminology table** (§3.6), the "describe, not predict" title logic, and the Discussion D5 swap slot.
- **Fig. 1C, a code-drawn single-unit decomposition** into lasting / passing / weekly / absence tracks, each labelled with its parameter. It is the best schematic of the three.
- **Fig. 3B, collective signatures with 20-seed q05–q95 bars against the observed value.** This shows P5 and P6 failing where the mean looks benign.
- **Table 1 structure:** a non-parametric-objects column, Gate v1 cells shown as `[pending]`, UB90 beside each point estimate, the worst-cell identity, and a reserved row for G3 arms.
- **Digit-free macro names** (`\PFourMean`), and the verification grep for bare digits.

**CUT / FIX**
- **About 5,400 words with 4 figures and a 10-column table** will typeset at 10 or more PNAS pages in 9-pt two-column. Six Results subsections plus a 900-word Discussion is a long-form paper.
- **Fig. 3A, the full 14×119 heatmap, is illegible at PNAS width:** 119 columns in 17.8 cm is about 1.5 mm per cell. Move it to the SI.
- **Fig. 3C, the complexity frontier,** plots Model A's Gate v1 on the same axis as ablation UB90. That mixes two evaluations on one y-axis.
- **Main Eq. (4) packs five relations onto one line** and will overflow an 8.7 cm column. $s_T$ is undefined in the main text.
- **Headings assert unrun results.** R5's "Removing any one mechanism breaks either turnover or forecasts" assumes the G3 arms B itself says have not run. Make the heading conditional or keep it as a placeholder.
- **SI with 19 sections** is too fragmented; many sections would be one paragraph long.
- **The file is called `pnas_main_9sc.tex`, but the requested name is `pnas_template_9sc.tex`.**

**Factual / epistemic audit**
- **`mallmin2026` is misattributed.** B calls it "PNAS… closest structural twin" and copies its heading and Discussion statistics. In `references.bib:243` `mallmin2026` is *Ecology Letters* 29:e70333. The PNAS exemplar in the T3 corpus is a different paper: C's `mallmin2024`, PNAS 121:e2312822121, which is **not in the bib** and is unverified. The exemplar statistics B quotes belong to the PNAS paper.
- **"50× fewer parameters at comparable Gate v1" mixes arms.** 50× is P4's ratio (9 vs ~500), but Gate v1 exists only for M0 (12 vs ~500 ≈ 42×; SYNTHESIS says ">30×").
- **Draft B's skels are clean,** with no hype vocabulary. B also correctly marks every P4 number `[REC]`.

### Draft C

**KEEP**
- **The strict Suite A / Suite B separation principle** (though not its placement; see below).
- **The densest and most complete source mapping** for the Results numbers: Track A per-panel numbers, the R9-B/R9-E lessons and the S3 limits.
- **Fig. 3B, the $D$ forest by panel with stacked $D_N/D_E$.**
- **Fig. 4A pairs AskReddit and memes with Facebook's flat top-54 share despite 31.5% turnover.** It is the only figure plan that puts Facebook in the head-concentration story, which fits the owner's framing.
- **Platform-as-row tables with commented future-row stubs.**
- **The SI §S8 negative-result registry.**
- **The complete `[ADD BIB]` list.**

**CUT / FIX: the worst AI-prose creep in the council, and some of it is factually wrong.**
- **Hype vocabulary inside the skels:** "100% pure closed-form", "proving 100% of forecasting power", "razor-sharp cliff", "explodes", "catastrophically", "model collapse", "breakthrough", "grammar" (15+ uses) and "precision instrument". This vocabulary was inherited from the PARSIMONY executive summary (lines 21, 43, 46). Gray bullets become prose, so these words must not reach the template.
- **Results 3 heading:** "Removing **any of the nine** parameters… triggers collapse". This is false. σ_L, φ, a_ξ and a_obs were never ablated, and A2/A3 were removed from the 12-sc parent.
- **Table 1 (12 columns: data signatures, fitted scalars and $D$)** is too wide for PNAS and mixes estimand types. Fitted values also mean little to a general reader. Move it to the SI.
- **Fig. 3D, Suite B in the main text,** contradicts C's own "never merged" rule. Suite B is the October model's comparison set, with its own cohort and estimators.
- **Discussion ¶5 and SI §S10 assume an owner decision.** "Freezing… P4 as a pre-registered parsimony comparator" is PARSIMONY §6 option (a), which the owner has not decided.
- **Label collision:** "P5"/"P6" as protocol predictions sit beside the P5/P6 ablation arms.

**Factual / epistemic audit (each item verified against the source)**
- **"C2… beats M0_R6 on forecasting across all 119 cells" (R2¶4) is false.** C2's worst rank cell is +1.54% (UB +2.36%), and FB h26 is +0.41% overall and +1.15% in the head (PARSIMONY §3). The mean of −0.19% sits within paired noise.
- **"Between 12 and 9 scalars every Goal 1 and Goal 2 metric stays flat" is false.** IG r1 goes 0.618→0.775, and RS head share goes 0.577→0.499.
- **R2¶3 lists "FB −0.37%, IG −0.83%, RS −0.11%/Head −3.83%" as panel results.** These are the FB h26, IG h13 and RS h52 cells (G4). R2¶4 does the same for C2.
- **"M0_R6 matching or beating Model A on frozen Gate v1" is wrong on IG** (0.306 vs 0.257).
- **Fig. 2D attributes the 17/17 rank-bin wins to "M0_R6, P4_m3_9sc and C2".** These were measured on R6 only (refused claim 7).
- **Fig. 1C plots the firm band 0.15–0.20 against raw γ.** This breaks refused claim 4 and C's own R1¶3 caveat.
- **"Concave turnover profiles arise from rank spacing alone rather than anti-conformist copying"** (R1¶4, D¶2) overclaims. The spacing effect comes from the earlier model on Submissions only (G6), and refused claim 4 forbids "size-blindness alone".
- **Eq. 1 writes $X\equiv\log(1+A)\approx\log N+\log E$** and then claims $|D_N+D_E-D|<10^{-10}$. Exactness needs $A=N\cdot E$ in the units being decomposed, so "≈" and "exact" cannot both hold.
- **Macro names with digits** (`\A2QuietMax`, `\A3HeadDelta`) are not valid TeX control sequences: `\A2QuietMax` parses as `\A` followed by "2QuietMax".
- **The `comment`-package skel fails in hide mode inside `\significancestatement{}`.** The class stores the argument with `\def` (`pnas-new.cls:430`), and `comment` reads source lines verbatim, so it cannot work on tokens that are already stored. It compiles with `\skeltrue` and breaks at release. That is the worst kind of toggle bug.
- **Unsourced:** "4-panel pooled 0.955 [0.889, 1.054]" and the whole Table 1 parameter atlas, taken from `parsimony_g1_results.json` with no record section.

### Ranking

Overall, B is the strongest source document (the hygiene and backbone map), followed by A (the honest language, registry and equations), then C (the inventory of numbers, with heavy overclaim to strip out). The consensus should take **B's spine, A's language, registry and equations, and C's figure ideas for Figs. 3–4**.

---

## 2. Adjudicating the six forks

**1. Title and terminology.** Use none of the three as written.
- B's "Nine parameters describe…" puts an integer in the title. That integer is owner-gated: P4 as headline model versus R6 as the registered primary (PARSIMONY §6 a/b/c). It is also ungated, since P4 has no Gate v1 result.
- C's "minimal… unifies" asserts minimality that was tested only along one path, and "unifies" is hype.
- A's title is a noun phrase built on an internal label.
- **Recommendation:** a declarative, integer-free title (§3.1). Adopt B's ban and extend it (§3.1).

**2. Economy.** Target **8 pages, ceiling 9, about 4,500 words** (excluding captions, table notes and references), with **4 figures and 1 table**.
- A's 4,000 cannot hold the caveats.
- B's 5,400 breaks 9 pages.
- **The parameter atlas goes to the SI** (Table S2). Fitted values on development panels invite over-interpretation, and a 12-column table does not fit. The main text gets one sentence on the cross-panel ranges of $s_{\rm vol}$ and $b_T$, once those values are recorded.

**3. Hook and order.**
- **Open on the concentration-versus-churn puzzle with a Facebook anchor:** the #1 page changes in 51.8% of weeks while the curve holds its shape. This is the owner's framing.
- Put AskReddit and memes in R5 as the rank≠share case.
- **Model early (R2), mechanisms after (R3).** A's weaving puts Eq. 1 inside an observation section, which makes R1 do two jobs. Readers need the model on the page before the ablation table means anything.

**4. Figures.**
- Fig. 1: B's schematic plus A's departure bars.
- Fig. 2: each mechanism shown as a measured fact beside its ablation consequence, the Sireci/Juul "inference beside the data" pattern. This replaces A's selected bars and C's split across Figs. 1–2.
- Fig. 3: the directional departure, following C's 3A–C.
- Fig. 4: rank versus share, plus forecast limits.
- **The heatmap goes to the SI** (Fig. S3). In the main text the anti-cherry-picking job is done by *all-cell dot strips* per arm in Table 1's companion panel (§3.4).
- **Suite B stays SI-only,** plus one R1 sentence on rank-jump crossing 1.56.

**5. Equations.** Use **three main-text groups:**
1. The stacked weekly model, in A's timing and B's line-per-relation readability, with the rank profiles on their own aligned lines.
2. The crossing/balance relation (all three drafts agree).
3. A's exact $D=D_N+D_E$, with $A=N\cdot E$ stated in its lead-in.

Reject B's five equations (column overflow) and C's standalone Eq. 1 (it is approximate, and its content belongs in Eq. 3's lead-in). The share identity goes inline in R5 text. Everything else goes to the SI.

**6. Hygiene. Adopt B's G1–G6 as the template's pre-drafting gate, implemented as statuses in A's registry:**
- **Each key number carries a status:** `rec` (recorded; prints the value, MODEL_STATUS § in comment), `rpt` (report-only; prints the value with a gray `†` when `\skeltrue`), or `pend` (unmeasured; prints "—" and a table-note "not yet run"). Once Round 10 is recorded, a status flip makes the change with no edits to the text.
- **P4/C2 Gate v1:** the column exists and the cells are `pend`. Text says external wins "were measured on the 12-scalar parent".
- **Ablation base:** a "Removed from" column (12 / 9 / 8) in Table 1. A2 and A3 say "in the 12-scalar parent". Reserve `pend` rows for P4−s_vol, P4−c_J and P4−absence. Until those run, no heading or Abstract says "any".
- **P4 rule:** two verdict columns, "point rule (+2%, 2 pp): pass" and "paired UB rule (+1%, coverage band): not met (+2.13%, RS h52 cov 0.940)". Never print "noninferior" without "by the point-estimate criterion".
- **Nulls:** a `\NullGen{key}` field per figure null ("12-scalar parent" or "9-scalar model"). Captions print it.
- **CI convention:** use one $D$ interval everywhere, the 50-cluster co-movement bootstrap ([+0.08, +0.19] for Comments), as SUBSTANTIVE and SYNTHESIS §5 do. Retire [+0.11, +0.16], name the convention in Methods, and set `interval_type` in the registry.
- **Recording:** Claude appends the Round 10A/10B MODEL_STATUS entries (MODEL_STATUS has a single writer) before the template is populated. If P4/C2 gates are run, they go in GATE_LEDGER. These are reversible development steps, but they come before drafting, not inside it.

---

## 3. Consensus blueprint

### 3.1 Title and terminology

**Primary title:** *Random growth with unequal volatility reproduces turnover and forecast uncertainty in online attention*

**Runner-ups:**
- (a) *Rare large moves and persistent differences in volatility govern turnover in online attention* (B #2: mechanism-first, integer-free).
- (b) *Nine parameters describe both turnover and individual movement in online attention* (B #1). Use this only if the owner makes P4 the headline model **and** its Gate v1 is logged.

**Banned in printed text and in skel bullets:**
- B's list: grammar, model collapse, ladder, worlds, universal, "for the first time", How-titles.
- Added: cliff, razor-sharp, prove/proof, pure, 100%, explodes, catastrophic, breakthrough, unifies, temperament, precision instrument, X-CRPS, Goal 1/Goal 2, Suite A/B, Track A, and arm codes in body prose.

Arm codes appear only in Table 1 and the SI, with descriptive names in the text ("the 12-scalar parent", "the 9-scalar model", "its closed-form variant").

### 3.2 Classification and budget

- **Classification:** Social Sciences (primary) and Applied Mathematics (secondary), dual. All three drafts agree. The owner confirms.
- **Length:** 8 pages, ceiling 9. 4 figures, 1 table, 3 equation groups, about 50 references.

| Block | Words |
|---|---:|
| Significance | 110–115 |
| Abstract | 205–210 (≤4 numbers) |
| Intro (unheaded, 4 ¶) | 520 |
| Results (5 subsections) | 2,400 |
| Discussion (4 ¶, outlook last) | 700 |
| Methods (6 short subsections) | 750 |
| **Total** | **≈4,700** (captions extra, ≈600) |

Numbers per skel paragraph are capped at **5 printed values**. The rest go to tables, figures or the SI. This rule is what keeps the paper readable.

### 3.3 Results headings (claim sentences; platform-free headings)

| § | Heading | Words | Displays |
|---|---|---:|---|
| R1 | Leaders turn over while the rank–size curve keeps its shape, and most exits are overtaking | 400 | Fig. 1A,B,D |
| R2 | Lasting, passing and weekly change, estimated from declared moments, generate both the hierarchy and forecasts | 450 | Fig. 1C; Eqs. 1–2 |
| R3 | Rare large moves, unequal volatility and rank-dependent noise each match an independent measurement and carry part of the fit | 700 | Fig. 2; Table 1 |
| R4 | Against this benchmark, large declines persist on Reddit, mostly through posting volume | 450 | Fig. 3; Eq. 3 |
| R5 | Holding first place is not holding share, and forecasts of spread outlast forecasts of direction | 400 | Fig. 4 |

In R3 the sentence "each mechanism is necessary" stays **out of the heading** until the G3 arms run. The last R3 paragraph states the equal-count closed-form variant's trade-off (C2: forecasts hold, Comments departures 0.0074 vs observed 0.0159).

### 3.4 Figures and the table

**Fig. 1. Stable shape, moving members, and the model**

| Panel | Content | Source |
|---|---|---|
| A | Rank–size curves by block, 4 facets; Facebook anonymized | B 1A |
| B | Share of top-k replaced versus k: dots for data, band for the 20-seed model (`\NullGen`) | B 1B |
| C | Code-drawn single-unit decomposition into tracks labelled with their parameters, plus a rank-profile inset | B 1C |
| D | Exit composition by panel, with weekly exit rate printed | A 1D |

**Fig. 2. Each mechanism: fact (top row) and ablation consequence (bottom row)**

| Column | Top row: independent fact | Bottom row: ablation consequence |
|---|---|---|
| (i) Rare large moves | Var/IQR²-implied ratio versus horizon, with smooth-sim reference | Head h52 Comments ΔCRPS with UB, A3 (base: 12) |
| (ii) Unequal volatility | Split-half thirds with placebo | Quiet-stratum ΔCRPS and coverage, A2 (base: 12) |
| (iii) Rank-dependent noise | Noise SD versus long-run rank | Rank-1 churn and departures with 20-seed bars, P5 (base: 9) |
| (iv) Size | γ_N, γ_E versus 0.50; **no firm band**; FB flagged as a narrow range | A1/P4 ΔCRPS (costs nothing) |

Two rows of four columns is about 4.2 cm per panel at 17.8 cm width, which is feasible.

**Fig. 3. Directional departure**

| Panel | Content | Source |
|---|---|---|
| A | Decile response: data, homogeneous model (`\NullGen`), Common-S3, all four panels | C 3A |
| B | $D$ forest with stacked $D_N/D_E$ | C 3B |
| C | Volume-retention partial r against the shuffle 95th percentile | A 3C / C 3C |

**Fig. 4. Rank versus share; the limits of forecasting**

| Panel | Content | Source |
|---|---|---|
| A | AskReddit/memes rank strip and share, beside Facebook's flat top-54 share | C 4A |
| B | Re-selected versus fixed-cohort head share, with stationary band | A 4C |
| C | Post-share × relative-karma identity | A 4D |
| D | 90% coverage by horizon, with a share-shift correlation (S2 vs S3) inset | A 4A/B |

**Table 1. The simplification path**

| Element | Content |
|---|---|
| Rows | M0 (12), P3 (10), **P4 (9)**, C2 (9), P5 (8), P6 (6), A2 (11), A3 (11), plus 3 `pend` G3 rows |
| Columns | free scalars · removed from · non-parametric objects · mean ΔCRPS · worst cell (UB90) [cell id] · max \|Δcov90\| · failing collective signature (sim vs obs) · point-rule verdict · UB-rule verdict · Gate v1 (`pend` except M0) |
| Companion | a slim **all-119-cell dot strip per row** as a figure-inset or margin graphic (no cell selection); full heatmap in Fig. S3 |

### 3.5 Equations

**Main text**
- **(1)** The stacked P4 weekly step: L, then ξ, then X | O, then the absence logit, on separate aligned lines; the rank profiles $\tfrac12\log V_\xi$ and $\log\sigma_{\rm obs}$ on one line with the shared $b_T$; $q(z)$ and the floor $f_B$ named and deferred to the SI. Each line must fit an 8.7 cm column.
- **(2)** $\sigma^2_{\rm lasting}(k)=\sigma_L^2+\lambda_J c_J q(z_k)^2$, the crossing rate $s_k=\sigma^2_{\rm lasting}/2S_k$, and $g(k)=-\tfrac{d}{dk}(k s_k)$. A's form, with $\lambda_J$ written symbolically and its value 0.02 given in the text.
- **(3)** A's exact $\mathcal D(\cdot)$ and $D=D_N+D_E$.

**SI only:** permanent rank, clamps, $q$, $v_i$ (code form), absence logit, variogram moment, jump gap, the filter, the $[X_{(2)},X_{(38)}]$ interval, S3 surge/drift, the share identity, and the M0 (12-sc) relaxations.

Under each main equation, a gray skel line gives B's count sentence: "nine estimated numbers; λ_J and the rank-K cap are fixed conventions; the starting curve is an input."

### 3.6 `skel` implementation (decisive)

Use **A's `\NewDocumentEnvironment{skel}{+b}`** for the body, together with a **command form for the abstract**. The toggle is read at use time, not definition time.

```latex
\newif\ifskel \skeltrue            % \skelfalse hides every scaffold
\definecolor{skelgray}{gray}{0.45}
\newcommand{\skel@open}{\par\smallskip\begingroup\sffamily\footnotesize\color{skelgray}%
  \begin{itemize}[nosep,leftmargin=1.4em,label=\textbullet]}
\newcommand{\skel@close}{\end{itemize}\endgroup\par\smallskip}
\NewDocumentEnvironment{skel}{+b}{\ifskel\skel@open#1\skel@close\fi}{}
\NewDocumentCommand{\skelitems}{+m}{\ifskel\skel@open#1\skel@close\fi} % abstract-safe
```

- **Abstract.** `\begin{abstract}\skelitems{\item …}\end{abstract}`. No `\begin` or `\end` appears in the source between the delimiters, so `pnas-new.cls:440` scans cleanly.
- **Significance.** `\significancestatement{\skelitems{…}}`, or the `skel` environment. Both work, because the tokens are stored and expanded later inside the mdframed minipage of `\FirstPageBreak`.
- **Reject C's `comment` package** (it breaks in stored arguments when hidden). **Reject B's define-time `\ifskel` branch** (the toggle must precede the definitions; this is fragile).
- **`\FirstPageBreak`** sits at a single marked point (after Intro ¶1) with `% RELOCATE after prose`. With `\skeltrue`, page 1 overflows regardless, and the template should say so rather than pretend.
- **Tags:** `\Obs \Mod \Abl \Dev` (B's names, digit-free).

---

## 4. Modularity (YouTube, Wikipedia, Reddit 2023–24)

**Combine:**
1. **A's keyed registry, generated, not hand-typed:** a script writes `paper/keynumbers_9sc.tex` from a CSV or JSON of records. Lookup is `\KN{panel}{arm}{estimand}` via `\csname kn@…\endcsname`. A missing key prints a red `[KN?]` with `\skeltrue` and is an error with `\skelfalse`. B's digit-free wrappers (`\PFourMean`) are thin aliases for prose readability.
2. **An evidence tier on every per-panel row and marker:** `Development` (open marker) or `Held-out` (filled marker, reserved and empty). B and C agree. A held-out result goes in its **own column group**, never in the development maxima (A).
3. **Platform-as-row tables** (C), with commented stub rows.
4. **Small-multiple facets in a fixed order** (FB, IG, RC, RS, then held-out), driven by the registry (B).
5. **A Discussion outlook slot** written as a swap sentence (B D5).
6. **Platform-free headings and equations** (B).

**Do not** pre-name future predictions with protocol codes (C's "P5/P6"). They collide with arm names, and they presume protocol adoption.

## 5. SI structure (10 sections; A's eight plus two of C's)

| SI section | Contents | Origin |
|---|---|---|
| S1 | Panels, instruments, exposure tier | Table S1 registry |
| S2 | Permanent rank, universes, strata | — |
| S3 | Model specification and parameter ledger | Table S2: free / fixed / input / non-parametric, plus the fitted atlas |
| S4 | Moment estimation and recovery | Recovery for P4 marked `pend` |
| S5 | Filtering, forecasting, evaluation design | Rules, interval, CRPS, Gate v1, noise floor |
| S6 | Full ablation | 14 arms × 119 cells; Goal-1 bands; heatmap; G3 rows; the mechanism map as Table S3 |
| S7 | External baselines | Gate v1 by round, 17-cell scorecard; arm attribution explicit |
| S8 | Direction and attribution | Robustness, calendar exclusions, Screen S3, S3 comparator |
| S9 | Rank, share and concentration | Re-selection, identity, named histories |
| S10 | Classic rivals (Suite B, verbatim, own conventions) and the negative-result registry | C S8 / A SI7 |
| End matter | Provenance manifest (A SI8) | Not a numbered section |

B's 19 sections are too fragmented. C's §S10 (protocol summary) is cut until the owner adopts a protocol.

## 6. Must-fix before `pdflatex`

**LaTeX and layout**
1. **The abstract delimiter trap** (`pnas-new.cls:440`): use `\skelitems` only.
2. **Use the class's `\significancestatement`** with `\skelitems` or the `+b` environment, never `comment`.
3. **No digits in macro names** (C's `\A2…`, `\A3…`).
4. **Every main equation line must fit 8.7 cm.** B's Eq. 4 and C's Eq. 2 overflow.
5. **Reuse `\FirstPageBreak` verbatim** (`pnas_draft.tex:25–47`) together with `\additionalelement{}`. Place it once, with a relocation note.
6. **The SI class is `article` 10pt,** as in `pnas_si.tex:5`. There is no `pnassupportinginfo` class in `paper/`. Use S-prefixed counters. For main↔SI references, either use `xr` (both aux files must exist, two-pass build) or hard-code "Fig. S3" through registry macros.
7. **Compile both modes** (`\skeltrue` and `\skelfalse`): pdflatex, then bibtex, then pdflatex twice. Check that the sidebar renders and that the abstract is not "BADLY FORMED".

**BibTeX.** Every key the three drafts cite exists in `references.bib` **except** sun2023, gelastopoulos2025, peng2022, gneiting2007, durbin2012, juul2021, sireci2023, george2023, kawakatsu2021, mallmin2024 and blau2024 (optional).
- **Verify `mallmin2024`'s PNAS metadata before adding it,** and do not describe `mallmin2026` as PNAS.
- Verify the `hindman2018` ch. 5 pages. The bib note "with B. Rogers" exists, and the `\iffinal` acknowledgment already appears in `pnas_draft.tex:265`.

**Numbers to reconcile**

| # | Item | Correct value / handling | Source |
|---|---|---|---|
| a | Comments $D$ CI | [+0.08, +0.19], one convention | SUBSTANTIVE / SYNTHESIS §5 |
| b | Gate baseline name | "persistence" | GATE_LEDGER |
| c | IG returning-share arrow | 35% (P5) → 0% (P6), or quote P4 26.5% without an arrow | PARSIMONY §4 |
| d | P4/C2 long-horizon cells | Label every one with its horizon | PARSIMONY §3, second table |
| e | Model A ratio | 12 sc ≈ 42× (">30×" in SYNTHESIS); 9 sc ≈ 55× (no gate) | SYNTHESIS §4.1 |
| f | C2 RS departures | Table value 0.0099; PARSIMONY §1 text says 0.0093, which is C1's | PARSIMONY §4 |
| g | P4 strict rule | UB +2.13% (RC h26 outer); RS h52 cov 0.940 (M0 itself 0.936) | PARSIMONY §2–3 |
| h | A2 maxima | Rank stratum +7.85% vs vol stratum +19.43%; say which family | PARSIMONY §3 |
| i | $v_i$ formula | Code form | `common_rankdiff.py:1483` |
| j | Unsourced values | 0.955 [0.889, 1.054] and C's parameter atlas need record sections or get removed | — |
| k | AI-model roster | Verify every name against execution records | — |

## 7. Owner-only decisions (the council must not settle these)

1. **The headline model.** Should P4 (9-sc) be the paper's centre while R6 (12-sc) stays the registered primary (PARSIMONY §6 a/b/c)? This decides the title, the Abstract's model sentence and Table 1's bold row.
2. **Title and claim language,** including whether "nine" appears and whether the verb is "reproduces" or "describes". Every Results heading is claim language.
3. **The opening anchor.** Should the paper keep the recorded Facebook-central framing (2026-10-21), or does the owner now want a Reddit community (AskReddit) on page 1 and in Significance?
4. **Sequencing.** Should the G-gaps be closed before the template is populated, or should it be built now with `pend` slots? The gaps are the Round 10 MODEL_STATUS entries, the P4/C2 Gate v1 runs, the three P4-based ablations, and recomputing nulls against P4. The development runs are reversible, but they are heavy jobs and their order is the owner's call.
5. **Disclosure.** The final AI-tool roster and roles, and the human-authorship attestation in Methods, are statements only the author can make. The owner also decides whether Common-S3 appears in the main text at all (Fig. 3A) or only in the SI.
