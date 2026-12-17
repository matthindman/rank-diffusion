# Round 1 visual and strategic critique

**Bottom line:** the four figures show about a third of the paper's evidence. Two of their eight panels are internal development history. Not one panel shows an uncertainty band, a CI or a null. The 20-seed bands needed to fix this already exist in the result JSONs, so most of the rebuild needs no new runs:
- `candidate_gold_benchmark_results.json` has `g1_s2`/`g1_s3` with `dec_y`, `head_share_blocks`, `turnover`, `lad_blocks` and `dep_*` as median/q05/q95, plus `emp_cluster_ci`.
- `rival_g1_results.json` and `companion_g*_results.json` have P4 and every rival arm with q05/q95.

---

## Part 1: The big picture

### 1. Are we visualizing the right things?

**What is shown now, against the template's 16 planned panels:**

| Template panel | Current coverage |
|---|---|
| 1A rank–size ladders + named breakouts | **None.** This is the paper's opening paradox and it has no picture. |
| 1B exit composition | Text strip under Fig 1B |
| 1C tail ratio vs smooth sim | Fig 1A (no sim bands) |
| 1D exits: data vs typical-movement fit vs 9-parameter model | Fig 1B, but with the **12-scalar Round 6** model and no bands |
| 2A portfolio test γ_N, γ_E with CIs | **Text box** in Fig 4A |
| 2B turnover by depth + geometry counterfactual | Fig 4A (no bands); +0.061 appears only in the text box |
| 2C volatility temperament | **None.** The memo calls it "the single most load-bearing parameter" and there is no figure for it. |
| 2D model schematic | None |
| 3A–3D model vs rivals, ablation cliff, calibration | **None.** The new 3-panel benchmark and Suite A have no figure. |
| 4A asymmetry hook vs null + S3 | Fig 2B, raw curves only, **no null** |
| 4B N/E split, D_N/D_E, retention r | Fig 2A (variance shares only) |
| 4C rank-1 tenure vs share | **Text box** in Fig 4B |
| 4D head share vs stationary band + exact decomposition | Fig 4B, no band; the decomposition is in a text box |

**Internal development plumbing that takes up main-figure space:**
- **Fig 3A:** variogram residuals of an internal 1-AR(1) variant.
- **Fig 3B:** the R3–R9 development-round frontier on Submissions only, scored on "Gate v1".

Neither carries a substantive finding. 3A belongs in the SI. 3B should not appear at all.

**The most important strategic gap:** "Display 1" in the rival report, the two-horn dilemma on one driftless Gibrat backbone, is the paper's central architectural argument and is the most persuasive single picture available:
- Calibrated to 1-week changes: **+84.7%** CRPS.
- Calibrated to lasting σ_L: **+18.5%** CRPS, with h=1 cov90 at 0.33–0.59 and departures 10–80× too low.
- Adding the passing layer: **+2.9%**.

It has no figure.

**A naming collision to resolve before drawing:** "two-timescale" means two different things in our documents.
- Display 1: lasting change plus passing waves.
- Fig 3A / R9-E: two exponentials for the passing part.

A reader who sees both will be confused. I recommend "lasting + passing" for the first and "fast/slow passing decay" for the second.

### 2. Proposed blueprint: four main figures, 17.8 cm wide, no suptitles

These rules apply to every figure:
- Native `figsize=(7.0, h)`; 7 pt labels, 6 pt minimum; bold 8 pt **A–D** tags outside the axes at top left.
- Okabe–Ito colors reserved for platforms only: Facebook `#0072B2`, Instagram `#E69F00`, Reddit Comments `#009E73`, Reddit Submissions `#D55E00`. Models get grays and black, never a platform color.
- Instagram always drawn with hollow markers and a lighter weight, to signal the §2z-c censoring apparatus.
- Dashed lines mean "model" everywhere, and nothing else.
- The title and claim go in the caption, not on the axes.

**Fig 1: A stable ladder with churning occupants, held together by heavy-tailed lasting change**
- **A.** Each block's rank–size ladder drawn as a thin line: log activity minus log activity at rank K, against log(rank/K), in four small multiples. Two or three Reddit trajectories are threaded through as rank tracks: r/shitposting #4,787→#2, r/antiwork, and r/AskReddit fixed at #1. *Story: the shape stays put while the names move.*
- **B.** Horizontal 100% bars per platform: still active below K / absent and returning within 13 weeks / unresolved, with the weekly exit rate as a right-hand column. *Story: exits are overtaking, not death.*
- **C.** Tail ratio against horizon, h = 1–52 on a log axis. Data are solid dots with bootstrap CIs; the smooth-diffusion simulation is a gray 20-seed ribbon. h ≥ 13 is shaded as the evidentiary region. *Story: the excess over smooth diffusion persists to a year.*
- **D.** Dot plot of simulated exits ÷ observed exits on a **log₂ axis**, centered on 1×: the typical-movement-only fit and P4, each with a 90% band. *Story: calibrating to typical movement starves turnover; rare large shifts restore it.*

**Fig 2: Size does not protect; volatility is a lasting trait**
- **A.** Forest plot of γ_N and γ_E with 90% CIs. Reference lines at 0.50 (independent items) and 0 (no diversification). Facebook hollow and flagged "3× range". Following the template's caveat, no firm bars are plotted on this axis. *Story: communities move as single correlated units.*
- **B.** Turnover by depth per platform: observed dots on P4 20-seed ribbons. An inset shows the paired geometry counterfactual, +0.061 [0.031, 0.091]. *Story: the flat top of the ladder makes leaders turn over faster.*
- **C.** Within each rank tier, next-half weekly variance of the quiet, middle and volatile thirds on a log scale, as slope lines per platform. The Poisson placebo is a gray band; split-half r is printed directly. *Story: a 2.85–3.85× persistent temperament.*
- **D.** Code-drawn schematic: one seeded simulated unit decomposed into L (with one visible jump), ξ, ε and absence ticks, summing to X. Each module carries its parameter. *Story: five modules, nine numbers.*

**Fig 3: One nine-parameter model where competing theories fail.** This figure is rebuilt around the new benchmark.
- **A. Two-horn dilemma** (Display 1). X-CRPS Δ against P4 by horizon, on a symlog or log-ratio y axis, for four arms: 1-state at 1-week σ, 1-state at lasting σ_L, Gibrat with the passing layer, and P4. One small multiple per platform. A thin strip beneath plots cov90 against the 0.90 target on a shared x axis. *Story: one timescale must fail either the week or the year.*
- **B. Rival fingerprint matrix.** Rows are the seven models. Columns are the 8 Goal 1 metrics × 3 platforms. Each cell is colored in band / above / below using a three-state diverging scheme, and a right-hand column gives the 14-cell mean CRPS Δ. *Story: each classic theory fails in its own characteristic way.* This replaces the old Submissions-only atlas numbers.
- **C. Ablation cliff** (Suite A). For each removed mechanism (s_vol, c_J, b_T, absence), the worst-stratum CRPS Δ with its 90% UB, paired with the one structural statistic it breaks. *Story: removing any one piece breaks something real.*
- **D. Calibration.** cov90 across the 98 stratum cells by horizon, as a strip or beeswarm, for P4 against R1, R2 and R5, with a 0.85–0.95 target band. *Story: individual intervals stay calibrated.*

**Fig 4: Where platforms break random growth**
- **A.** Decile hook as **excess over each panel's own S2 20-seed band**, in 2×2 small multiples. The S3 comparator is dashed on Reddit; D with its CI is printed in each corner. *Story: Reddit declines persist; Instagram reverses sign.*
- **B.** Three linked strips per platform:
  - lasting-variance shares of N and E as separate dots (not stacked);
  - the D_N/D_E split;
  - retention partial r against the shuffle 95th percentile.
  *Story: lasting change flows through volume on Reddit and through reach on Meta.*
- **C.** Weekly rank-1 occupancy as a tick strip for r/AskReddit and r/memes, above their annual share lines, with Facebook's top-54 share as the mirror case. *Story: holding #1 is not holding share.*
- **D.** Re-selected head share against the stationary 20-seed fan, with the fixed-2019 cohort as endpoints only and newcomer-replacement brackets on both platforms. A small companion axis shows log share = log post share + log relative karma per post. *Story: deconcentration came through posting volume, not per-post value.*

If the memo can take a fifth figure, split Fig 4 into 4 (A–B) and 5 (C–D). For PNAS, keep four.

---

## Part 2: Figure-by-figure critique

### Problems shared by all four figures
1. **Wrong physical size.** The figures are designed at 31 cm. At 17.8 cm every annotation renders at 4.3–4.8 pt, below the PNAS minimum. Line widths of 2.3 pt are also heavy once scaled.
2. **Zero uncertainty in eight panels.** AGENTS.md requires bands and ≥20 seeds for head claims. Fig 4A (head turnover), Fig 4B (head share) and Fig 2B (top decile) all violate it.
3. **Wrong model.** Fig 1B and Fig 3B use Round 6 (12 scalars). The paper headlines P4 (9 scalars), and `rival_g1_results.json` has P4 with bands.
4. **Collisions in color and line style.**
   - Fig 1B's "model" bars are blue, which reads as Facebook.
   - In Fig 2A, the E segments are Instagram amber and the N segments are Comments green.
   - Fig 3B paints development rounds in platform colors.
   - Dashed lines mean simulation in 1A, Instagram data in 2B and 4A, a fixed cohort in 4B, and a variant model in 3A.
5. **Jargon on the canvas:** Track A, Round 6, R9-B/D/E, Gate v1, sc, §2z-c, §2z-dc §6, §2z-dk, Era A, 1-AR(1), φ_f, "conv.", S2, ρ (never defined), "Champion", "meta".
6. **Structure and provenance.**
   - Suptitles ("Finding N:") and claim-titles on every axis; "A." is inline in the title rather than a standalone bold tag.
   - Everything is bold, so there is no typographic hierarchy.
   - File numbers do not match finding numbers: fig2 is Finding 3, fig3 is Finding 5, fig4 is Findings 2 and 4.
   - Fig 3 and Fig 4B use hard-coded arrays ("verified above") instead of JSON reads.
   - The docstring says "3 figures" but the script makes four.

### fig1_universal_backbone_jumps.png
**Panel A**
- The legend shows one gray dashed "simulation" key, but the simulated lines are drawn in each platform's color at alpha 0.7. The key does not match the lines.
- The four simulated lines overlap into an unreadable bundle between 1.1 and 1.7, and they have no seed bands.
- The shading highlights **1–13 weeks**. The memo says the h=1 ratios are inflated by spikes and band mixing, and that "the real evidence … sits at h = 13–52." The emphasis is backwards.
- The "Gaussian = 1.0" line is not the relevant null, because the smooth simulation itself sits at 1.48–1.68 at h=1. Plot data ÷ simulation, or data on a simulated ribbon.
- The title claims 1.6–2.3× "at 52 wk", but Instagram has no 52-week point (its series ends at 26 weeks, 1.71). Say so.
- Submissions dominates the y range (up to 4.3) and flattens the others. Use a log y axis or small multiples.
- The y label "Total variance / IQR-implied variance" is opaque to a general reader. Try "Tail weight (variance ÷ Gaussian variance implied by the IQR)".

**Panel B**
- No bands.
- "68%" appears twice with different meanings: Facebook's bar value is 68% of observed, while the title says exits are "68% low" for Submissions.
- The full model **overshoots to 132–134%** on Facebook and Submissions with no comment. P4 is similar: Facebook 0.0444 against 0.0331 observed. That should be shown honestly on a log₂ ratio axis, where 0.5× and 2× are symmetric.
- The y range runs to 188 so the legend has room, which wastes about 20% of the panel height.

**Footer strip**
- The "crossing share of exits" text box floats detached under Panel B. It is the template's entire Panel 1B, reduced to a caption.

**Missing:** template panels 1A (ladders) and 1B (exit composition).

### fig2_feeds_vs_communities.png
**Panel A**
- The **Facebook bar exceeds 100%**: the covariance term is −1%, the code clips it to 0, and E+N stacks to about 101%. The negative term is silently dropped.
- Stacked shares cannot show negative covariance. Use dot or diverging bars, with covariance below zero.
- The "5%" label for E on Reddit Comments sits inside a sliver, brown on amber, crossing the edge.
- The group headers make claims the panel does not show: "FB drift clamped 0 (z≈−5)" and "Matched-86w excess ρ>0".
- **Grouping Instagram under the same header as Facebook hides its opposite-sign D (−0.087).** The memo explicitly refuses a feeds-versus-communities law.
- The x labels are inconsistent: "(Broadcast)" and "(Creator)", but no type label for Reddit.
- The direct segment labels make the large legend below redundant. Label the segments once on the first bar and drop the legend.
- The D_N/D_E split and retention r are missing; template 4B asks for both.

**Panel B**
- **The most serious honesty problem in the set.** The title says "~3× more than gains *above null*", but no null is plotted.
- The S2 null slopes the other way: for Comments it predicts +0.084 for the worst fallers and −0.058 for the top risers. Showing the null would make the finding **stronger** and honest. Plot excess over each panel's `g1_s2.dec_y` band and add `g1_s3` on Reddit.
- The window lengths differ (Facebook 86 weeks total, Instagram 52, Reddit 213), but the raw ΔX values share one y axis in log units. Plot the unit-free persistence ratio E[ΔX₂]/E[ΔX₁] per decile, which is exactly how D is defined.
- No CIs. `emp_cluster_ci` exists. Note that for Submissions it gives D ∈ [0.182, 0.266] while the memo quotes [0.15, 0.28]; pick one declared CI source.
- ρ appears in the legend but is never defined.
- The arrows are long and cross other lines; "Top-decile gains hook down" lands where the deciles 9–10 lines tangle.
- Instagram is dashed, which elsewhere signals a model.

### fig3_multiscale_and_pareto.png
**Panel A**
- It is a residual plot of a model variant the paper does not use, so it belongs in the SI.
- The "±1% band (2-timescale fit)" legend entry is a reference band, not a fit.
- The two-exponential overlay is drawn only for Submissions; Facebook's two-exponential series is defined in the script but never plotted.
- The 39-week points are plotted but the tick is unlabeled.
- "Loses 14/17 CRPS" is a claim stuffed into an annotation with no data behind it.
- It reuses the "two-timescale" name for a different idea (see Part 1).

**Panel B**
- It is development history (R3–R9), unreadable without the record, and covers one panel only.
- The y range of 0.374–0.402 with no uncertainty magnifies differences of about 1–5% that may be within origin noise.
- The connecting "frontier" line implies a continuum between discrete models. It is technically non-dominated, but **R8 beats the starred "Champion" on the y axis**, and **P4 is absent**.
- The dashed 0.165 line passes through the "R6 Champion" label, and the R9-B and R9-D labels collide with the vertical lines.
- Persistence beats the champion on the x metric, and the plot does not explain this.

**Missing:** Finding 5's actual headline, volatility temperament and calibrated coverage, is not drawn anywhere.

**Recommendation:** replace the whole figure with Blueprint Fig 3.

### fig4_scale_and_concentration.png
**Panel A**
- The title says "Weak Diversification", but the diversification evidence (γ) lives only in the text box. This is a text box doing a chart's job.
- **Incompatible block periods share one y axis:** Facebook per half-year, Reddit per year, Instagram per quarter. Plot the head-minus-body gradient within each platform, or small multiples with each platform's own P4 band.
- The "Top 10" point rests on 7–9 events but is drawn with full weight. It makes Submissions look as if it has a head gradient (30% against 18%) that the memo explicitly denies. Use a hollow marker with a binomial CI, or drop it.
- No model bands, although template 3A asks for exactly this pairing.

**Panel B**
- **The "fixed 2019 head" lines are two-point dashed lines.** They imply measured 2020–21 values that do not exist. Draw endpoint markers only, or compute the yearly values.
- **The stationary band is missing** (Submissions [49.0, 64.2], Comments [55.5, 61.8]), and it is the core of the claim. `g1_s2.head_share_blocks` holds it.
- Only Submissions gets the newcomer bracket; Comments' 46% is missing.
- The legend repeats the numbers that the lines already show.
- The y range of 2–82 wastes 0–20 and 70–82.
- The y label does not say which top-K forms the denominator in each year.
- The callout box ends in "ROSE … average!", which is not publication register. Its content is two of the template's panels: 4C (tenure against share) and 4D (the post-share × karma-per-post decomposition).

---

## Owner-gated item, and one inconsistency
- Template Fig 3B and Table 1 Panel A still cite the October Submissions-only atlas (neutral copying top-10 0.04, Zipf growth 0.13). Moving them onto the 3-panel benchmark changes the paper's claim language, so that is your call.
- The rival report's §5 lists "R5 + shared transient noise layer" as *declined*, but §3B reports that run. One of them needs reconciling before it is cited in a caption.

I saved the blueprint and a verification checklist to `/Users/hindman/.claude/plans/round-1-visual-transient-map-of-66a0ea74-6511-4f05-a594-c2990041fc6b.md` for the implementation round. That file is the only thing I wrote.
