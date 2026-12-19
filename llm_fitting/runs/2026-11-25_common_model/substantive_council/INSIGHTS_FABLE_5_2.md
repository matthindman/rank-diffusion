# Churn Holds Up the Hierarchy: An Independent Synthesis of What the Rank-Diffusion Program Reveals About Digital Attention

*Independent synthesis, Claude Fable 5.1, 2026-11-27. Read-only. Written blind to the program's own synthesis documents (`SYNTHESIS_ROUNDS_1_TO_9_2026-11-27.md`, `SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md`, and the substantive figures), which were not opened. Zero contact with sealed or exposure-unknown data. No Facebook page or Instagram account is named; Reddit communities are named only where they appear in `llm_fitting/runs/2026-10-18_pnas_push/out_head_named.txt`.*

---

## 0. Scope and how to read the numbers

This report asks one question of the rank-diffusion program: what has it actually taught us about how online attention works? It sets aside most estimation mechanics and keeps only the modeling facts that illuminate a real phenomenon or mark a genuine scientific boundary.

**Evidence base.** Four DEVELOPMENT panels, all weekly, all ranked by a closed top-K universe with permanent-rank stratification:

| Panel | What is measured | Span | K (scored universe) | Source |
|---|---|---|---|---|
| Facebook pages, Era A (`facebook_a`) | page interactions, CrowdTangle tracked sample | 86 weeks, 2020-11 to 2022-06 | 3,500 | `EXPOSURE_LEDGER.md` |
| Instagram accounts (`instagram_hm`) | "a"-matching post activity, through the §2z-c censoring apparatus | 52 weeks of 2023 | 10,000 | `EXPOSURE_LEDGER.md`, MS §2z-cx |
| Reddit comments (`reddit_comments_ext`) | comment karma by community | 213 weeks, 2018-12 to 2022-12 | 12,500 | `REPORT.md` §3 |
| Reddit submissions (`reddit_submissions_long`) | submission karma by community | 212 weeks, 2018-12 to 2022-12 | 5,000 | `REPORT.md` §3 |

**Provenance conventions.** "MS §2z-xx" is a section of `llm_fitting/MODEL_STATUS.md`. "REPORT §n" is `llm_fitting/runs/2026-11-25_common_model/REPORT.md`. "Champion JSON" is `round6_meta/final_bench/candidate_gold_benchmark_results.json`, the Round 6 model that the record calls the development champion (MS §2z-ea). Other round reports and diagnostic JSONs are cited by file name. Every number below was read from one of these files in this session.

**Evidence tier.** Everything here is DEVELOPMENT evidence. The record is explicit that nothing has been adopted as a paper claim and that confirmation awaits pre-registered contact with held-out data (MS §2z-ea, §2z-eb). Section 5 draws that boundary.

---

## 1. The phenomenon and the instrument, in plain words

Every week, each community, page, or account on a platform draws some amount of attention. Sort them from most to least and you get a **ladder**: a rank-size curve. On every platform studied, the ladder is steep and remarkably stable in shape from year to year. Yet the names on its rungs change constantly. The program's central question is how both can be true at once.

The instrument is a stochastic model of one entity's log-attention as three parts (header of `llm_fitting/common_rankdiff.py`):

- a **lasting level** that random-walks (the slow, permanent part of a community's fortunes);
- a **passing swing** that fades in a few weeks (a viral week, a news cycle);
- weekly **measurement noise**.

Everything is estimated by **permanent rank**, meaning an entity's average position over time, never its current rank. Current rank selects on noise: whoever is on top this week is disproportionately someone having a good week, and will regress for that reason alone. Many "findings" in this field are that artifact. The program's discipline on this point is one reason its results are worth taking seriously.

The common model that emerged from Rounds 1 to 9 has 12 scalars for its symmetric core and 14 to 16 for its asymmetric extension, every one identified from a declared moment and none tuned to a score (REPORT §3; MS §2z-ea). It replaced a predecessor with about 500 knot-level parameters. For a reader outside the field, the important point is not the count but what it buys: the same handful of numbers, fitted the same way on four very different platforms, reproduces the ladder, the turnover, and the individual movement well enough that the differences between platforms become interpretable.

---

## 2. Five centerpiece insights

### Insight 1. A durable hierarchy is held up by constant turnover, and the balance is quantitative: crossings at any rank boundary arrive at the rate volatility and crowding predict

**The claim.** The stable shape of the attention ladder is not evidence of entrenchment. It is a dynamic balance. At every rank k, incumbents above k slide relative to the pack, and entities cross the k-boundary from below at a rate set by two measurable things: how much lasting volatility entities have (σ²) and how crowded the ladder is at that rank (its local slope S). The predicted crossing rate is σ²/(2S) per member. The ladder holds its shape when crossings and slides balance. Without volatility the head collapses; without the slide the ladder steepens without limit.

**Why it matters.** This turns a descriptive regularity (power laws of attention) into a mechanism with a testable prediction and a counterfactual. It says what would happen to concentration if either volatility or the incumbents' decline changed. It also reframes "lock-in": the leaders are not locked in; the *shape* is.

**Evidence nuggets.**

*Crossings measured against the prediction σ²/(2S), ratio of measured to predicted (1.00 is perfect):*

| Platform | Rank cut-offs tested | Ratio range | Cells in band | Source |
|---|---|---|---|---|
| Reddit comments | K/64 to K (7) | 0.98 to 1.22 | 7 of 7 | MS §2z-cm |
| Facebook pages, Era A | K/16 to K (5) | 0.77 to 1.17 | 5 of 5 | MS §2z-ct |
| Instagram (apparatus) | K/16 to K (5) | 0.94 to 1.12 | 5 of 5 | MS §2z-cx |
| Reddit submissions | K/64 to K (7) | 0.61 to 1.86; body 0.87 to 0.97 | 3 of 7 (head variance too noisy to test) | MS §2z-cm |

*The champion model, fitted without ever seeing the crossing ratio, returns boundary ratios of 1.015 (Facebook), 0.993 (Instagram), 1.013 (comments), 0.996 (submissions)* (champion JSON, `g1_s2.boundary_ratio`; MS §2z-ea).

*What the balance rules out and what it does not* (planted worlds calibrated to the data's turnover, MS §2z-dc §4 and §2z-dj):

| Rival dynamics | Pooled crossing ratio | Verdict |
|---|---|---|
| Jumps to random ranks | 1.56 | excluded |
| Neutral copying | 0.58 | excluded |
| Rank-only dynamics (no level) | 2.4 to 3.6 | excluded (MS §2z-cv via `PROGRAM_STATE.md`) |
| Log-rank diffusion on a fixed ladder | 1.05 | **not** excluded |

*Thirty-year counterfactuals from the observed ladder, 20 seeds* (MS §2z-dj R6): slide without volatility flattens the head shape by 90% (submissions) and 61% (comments); volatility without slide steepens it by 67% and 28%; both together end within 5 to 16% of a run started from perfect equality. From a flat start the hierarchy forms within about a decade with slope σ²/(2·slide) within 4% on submissions and 10% on comments (MS §2z-dg A3-4).

*The crossing gain is steady while everything else swings.* On comments the reordering term is +0.08 to +0.11 log units every half-year at every rank tested, in all 18 cells, while the members' own drift swings from −0.29 to +0.07 (MS §2z-cr).

*Turnover at every scale follows from churn and slope.* The exact form for a log-linear ladder, f_k = v_k + (1 − v_k)·E[1 − exp(−D⁺/S_k)], holds in all 48 cells with ratios 0.82 to 1.18 and median 0.98 on each ladder (MS §2z-dg A1; derived post hoc, zero free parameters).

**Case study (names permitted).** r/AskReddit held rank 1 on the comments ladder in 209 of 213 weeks while its share of the top 12,500's karma fell from 11.3% to 4.9%. r/memes held rank 1 on submissions in 196 of 212 weeks while its share fell from 7.0% to 1.8% (`out_head_named.txt`; MS §2z-dj R5). Rank 1 looked perfectly entrenched; the attention behind it halved and then halved again. Rank is a poor measure of entrenchment. On Facebook the opposite face of the same kinematics shows: the rank-1 page changes in 52% of weeks (champion JSON, `emp.occ_change`), yet the top 54 pages' share of attention sat at 0.239, 0.222, 0.229 across three blocks. Names churn; the shape holds.

**Slide-ready figure.** *"Crossings arrive on schedule."* Horizontal axis: rank cut-off k on a log scale from K/64 to K. Vertical axis: measured crossings divided by predicted σ²/(2S). One line per platform with 5 to 95% bootstrap bands, a horizontal reference at 1.0, and a shaded acceptance band [0.85, 1.18]. Overlay in grey the three excluded rivals (random jumps rising to 2.2 deep in the ladder; neutral copying at 0.58; rank-only dynamics at 2.4 to 3.6). Punchline: four platforms, two metrics, one censored instrument, all on the line; the rivals are not.

**Skeptical audit.**

- *"Isn't this an identity? Any level diffusion gives crossings ≈ σ²/2S."* Partly yes, and the record says so: for a level diffusion the boundary test is a near-identity by cumulant expansion (MS §2z-da; theory note §8). What the test establishes is that attention moves in *level space* with the ladder itself moving, and it rejects rank exchange, random jumps and copying. It does not by itself choose a mechanism. The paper should say exactly that.
- *"Stochastic portfolio theory (Fernholz) already has this as the gap identity."* Correct; the mathematics is not new (MS §2z-cm theory note). What is new is predicting the crossing rate from independently measured volatility and crowding, testing it rank by rank with named cohorts on digital attention, and the application. Baker & Smyth 2026 and Gomez 2023 are the nearest competitors; Gomez already predicts displacement from volatility and tail index on the Forbes 400 (MS §2z-db). The novelty claim must be narrow: the whole-ladder test under heavy passing movement, with rank exchange excluded.
- *"Submissions fails at ranks 300 to 600."* It does (0.61 to 0.72 by every estimator, MS §2z-cu/cv). The record shows this depends on the frame: 1.04 on the universe frame versus 0.80 on the full panel (MS §2z-ds R17-B), so the shortfall is carried by communities outside the frame, not by the law failing inside it. State it as an open residual.
- *"It is all in sample."* True. Out-of-time, the balance predicted ahead holds on comments (pooled 0.944) and fails on submissions (0.617) (MS §2z-dc §3). Held-out confirmation is pending (Section 5).

---

### Insight 2. Size does not protect: volatility is almost size-blind, a community's attention moves as a unit, and so the very top turns over fastest

**The claim.** In most economic systems, big units are steadier than small ones because they are portfolios of semi-independent parts; for firms the standard deviation of growth falls with size roughly as size^−0.2. Online attention is different. A community with two million comments a year fluctuates about as much, in proportional terms, as one with fourteen thousand. Because nothing damps the top, and because the ladder is flattest at the top (neighbours there are closest together in log attention), the leaders change places fastest.

**Why it matters.** It overturns the intuition that scale is a moat in attention markets. It also explains, without any special mechanism, why the top ten turns over faster than the top thousand.

**Evidence nuggets.**

*Size–volatility exponent β (sd of one-year change ∝ size^−β), octave strata of permanent rank* (MS §2z-dc §5):

| Ladder | Raw β, year 1 | Raw β, year 2 | Lasting β | Firms (reference) |
|---|---|---|---|---|
| Reddit comments | 0.075 (0.061 to 0.093) | 0.059 | 0.047 (0.025 to 0.078) | about 0.15 to 0.2 |
| Reddit submissions | 0.045 (−0.013 to 0.143) | 0.082 | 0.070 (0.032 to 0.128) | |
| Facebook pages | 0.008 (−0.032 to 0.063) | | | |

Over the comments range of ×650 in activity, a firm-like β of 0.2 would make the standard deviation fall 3.7-fold; it falls 1.6-fold.

*Is a community a portfolio of its items?* Exponent γ of the sd against item count (independent items would give 0.5) (MS §2z-dc §6):

| Ladder | γ, engagement per item | Items' share of variance |
|---|---|---|
| Reddit comments | 0.042 (0.015 to 0.069) | 0.86 |
| Reddit submissions | 0.120 (0.085 to 0.179) | 1.05 |
| Facebook pages | 0.072 (−0.035 to 0.250) | 0.24 |

Engagement per comment moves by a near-constant 12 to 15% a year at every size. Attention to a community moves as a unit.

*Turnover by depth, share of the set replaced in a year* (champion JSON, `emp.turnover`):

| Platform | Top 10 | Top K/64 | Top K/16 | Top K/4 | Top K/2 |
|---|---|---|---|---|---|
| Facebook | 0.350 | 0.315 | 0.259 | 0.237 | 0.205 |
| Reddit comments | 0.267 | 0.209 | 0.187 | 0.162 | 0.154 |
| Reddit submissions | 0.300 | 0.179 | 0.189 | 0.162 | 0.153 |
| Instagram (apparatus) | 0.267 | 0.263 | 0.313 | 0.295 | 0.287 |

On three of four ladders the top turns over fastest. Instagram is flat; see the audit.

*Geometry isolated.* Holding the calibrated dynamics fixed and swapping only the starting ladder, the data's ladder raises head turnover over the body by 0.061 (0.031 to 0.091); size dependence lowers top-10 turnover by only 0.01 to 0.03 (MS §2z-dk R9). The top turns over fastest *because the hierarchy is flattest there*, not because of any extra fragility of leaders (MS §2z-dj).

*Who stays is forecastable from movement alone.* An ex ante forecast of each member's chance of staying in the top k, built from measured movement with no retention outcome used, beats a constant-turnover baseline by 13 to 21% in Brier score on all four ladders, within 0.0006 to 0.0048 of a logistic fitted to past outcomes (MS §2z-cy, corrected in §2z-da). But incumbents are stickier than average movement implies, by 2 to 5 points at the first horizon and 5 to 17 at longer ones, except at the very top of Reddit, which lost members faster than forecast at 1.5 to 2 years.

**Case study.** r/dankmemes was the second-largest submissions community in 2019 at 5.6% of head karma and fell to 0.8% by 2022; r/PewdiepieSubmissions, third at 2.7%, fell to zero (`out_head_named.txt`). Among the 31 communities that entered the 2022 submissions head, r/shitposting came from rank 4,787, r/antiwork from 1,326, r/Eldenring from 3,020, and several (r/196, r/Superstonk, r/ukraine, r/whenthe, r/Hololive) from outside the universe altogether. Size at the start of 2019 did not predict who would still be at the top in 2022.

**Slide-ready figure.** *"Scale is not a moat."* Horizontal axis: log of mean yearly attention by octave of permanent rank. Vertical axis: log standard deviation of the one-year change in log attention. Three platforms as point series with bootstrap error bars. Two reference lines through the data's mean: slope −0.2 (firms) and the fitted slope (−0.05 to −0.08). Inset: the turnover-by-depth profile for Facebook and the two Reddit ladders, with a flat-ladder control (the R9 constant-slope world) in grey. Punchline: the firm line misses every point; the top turns over fastest only when the ladder is steepest below and flattest above.

**Skeptical audit.**

- *"The raw β estimator is biased."* It is, and the record proved it: a planted β of 0 reads 0.062 and a planted 0.2 reads 0.094 (MS §2z-dj R7). The raw exponent cannot place Reddit against firms. The claim must rest on the lasting β (0.05 submissions, 0.06 to 0.13 comments, Facebook two-step 0.02; MS §2z-dj §3) and on the controlled geometry comparison, not on the raw number.
- *"Survivorship."* Two to seven percent of the lower strata drop out by presence, biasing β down (MS §2z-dc §5). The range is only two to three decades of size, and the units are karma and interactions, not views.
- *"Submissions β is fragile."* 0.00 to 0.19 when one stratum is left out (`PROGRAM_STATE.md`, §2z-df). Say so.
- *"Instagram's top does not turn over fastest."* Correct, and the paper must not claim it does. Instagram's weekly observation noise is the highest of the four (σ_obs at rank K is 0.85 against 0.44 on Facebook and 0.30 to 0.32 on Reddit; champion JSON parameters) and 7.7% of accounts are absent in a given week at rank K. Whether the flat profile is the platform or the censoring apparatus cannot be told from one year.
- *"Size-blindness exposes the top" was withdrawn.* Yes (MS §2z-dj). The surviving statement is weaker and cleaner: no size protection, and the head's flat slope, together produce the fast top.

---

### Insight 3. There are two kinds of platform: broadcast feeds are noisy and memoryless, community platforms are quiet but carry year-scale memory, and the difference lives in *which channel* attention moves through

**The claim.** Fitting the identical model to all four panels, the parameters that govern the ladder's balance are nearly universal, while the parameters that govern memory split the platforms cleanly in two. Facebook and Instagram (broadcast or creator feeds) have large week-to-week noise, no persistent entity drift, and movement dominated by engagement per item: a page's attention changes because each post gets more or fewer reactions. Reddit (a community platform) has low weekly noise, a persistent drift with a half-life of about a year, strong positive year-to-year persistence, and movement dominated by participation: a community's attention changes because the number of posts and comments changes.

**Why it matters.** It is the first cross-platform typology in this program grounded in dynamics rather than in design descriptions, and it makes a sharp, testable prediction for the held-out platforms: YouTube channels should behave like feeds, Wikipedia articles like event-driven feeds with strong surges, and the Reddit bridge should reproduce the community signature.

**Evidence nuggets.**

*What is universal* (REPORT §3; champion JSON parameters):

| Quantity | Facebook | Instagram | Comments | Submissions | Reading |
|---|---|---|---|---|---|
| Passing persistence φ (weekly) | 0.84 | 0.93 | 0.93 | 0.93 | half-life 4 to 10 weeks everywhere |
| Entity volatility spread s_vol (log-variance SD) | 0.745 | 0.759 | 0.692 | 0.718 | the same 1.4× spread in SD on every platform |
| Share of top-K exits that are immediate crossings | 95.7% | 76.2% (+21.8% absent then back within 13 weeks) | 98.9% | 99.2% | true exit is rare; permanent attrition 0.0001 to 0.0004 per week |
| Weekly innovations bounded (standardized 99.9th percentile) | 4.3 | 3.6 | 4.8 | 5.2 | no infinite-variance tails (`stage1_parsimony_predict_results.json`) |

*What splits the platforms:*

| Quantity | Facebook | Instagram | Comments | Submissions | Source |
|---|---|---|---|---|---|
| Weekly observation noise σ_obs at rank K | 0.44 | 0.85 | 0.32 | 0.30 | champion JSON |
| Weekly absence rate at rank K | 1.0% | 7.7% | 1.4% | 0.18% | champion JSON |
| Persistent entity drift σ_d (per week, half-life 52 w) | 0.000 | unidentified (T = 52) | 0.0096 | 0.0092 | champion JSON; MS §2z-dy |
| Year-apart persistence ρ of changes (gapped) | −0.095 [−0.112, −0.080] | −0.021 [−0.034, −0.010] | +0.145 [0.135, 0.156] | +0.155 [0.138, 0.171] | champion JSON `emp`, cluster CIs |
| Share of lasting variance in item supply vs engagement per item | 27% / 74% | 22% / 63% | 77% / 5% | 65% / 27% | `stage1_asymmetry_results.json`, `lasting_var_wk` |
| Consecutive decline runs r₂ against permutation null | 1.02 (null 0.95 to 1.05) | 1.25 | 1.29 (null ≤ 1.03) | 1.25 (null ≤ 1.04) | `stage1_asymmetry_results.json` |

*Like for like.* Cutting both Reddit ladders to Facebook's 86 weeks and dates and scoring with Facebook's own statistics against each platform's homogeneous worlds, Reddit's excess persistence over its matched control is +0.06 to +0.15 against Facebook's +0.01 to +0.06 (MS §2z-dv R19; 4 of 4 expectations met). The contrast is not an artifact of panel length or period.

*Crossing rates differ even though the balance holds.* Facebook's boundary crossings run at 4.4 to 10.8 per page per 1,000 weeks, about twice Reddit's 2.3 to 4.7 (MS §2z-ct, §2z-cm); Instagram's 9 to 12 are two to three times Reddit's, partly passing swings at 14- to 28-week spacings (MS §2z-cx). Feeds move faster; the ladder still balances.

**Case study.** On Reddit the persistence is in participation. Within year-apart changes, the item count carries persistence of +0.14 to +0.19 while activity per item carries +0.02 to +0.07 (MS §2z-dg A4). The submissions head's share of all posts in the top 5,000 fell from 22% to 9% between 2019 and 2022 while its karma per post *rose* from 2.25 to 3.92 times the average; the head's posts fell from 33 million to 17 million while the top 5,000's posts rose from 149 million to 197 million (MS §2z-dj R8; §2z-dk G10). The leaders did not become less engaging; fewer people posted to them. On Facebook, by contrast, the entire fading-surge third-moment signature sits in engagement per item (`stage1_asymmetry_results.json`, `per_item_E`: μ21 −0.139, μ12 +0.167): a page's good month is a month of posts that each did well, and it fades.

**Slide-ready figure.** *"Two platform fingerprints."* A two-panel scatter. Panel A: horizontal axis, share of lasting variance carried by item supply (0 to 1); vertical axis, year-apart persistence ρ with cluster-bootstrap bars. Four labelled points: Facebook and Instagram in the lower left, both Reddit ladders in the upper right. Panel B: the same four platforms as bars for φ and s_vol, nearly identical heights, with a dashed universal band. Punchline: the knobs that hold the ladder are shared; the knobs that give memory are not.

**Skeptical audit.**

- *"Instagram's zero drift is not a finding."* Correct, and the record corrected itself: the drift estimator returns zero whenever the panel is shorter than 75 weeks, and Instagram has 52 (MS §2z-dy §2). The feed claim rests on Facebook (86 weeks), where matched-length 86-week Reddit cuts recovered σ_d of 0.0085 to 0.0107 while Facebook returned 0.000 (`round2a_diagnostics.json`, D3). One platform per side is thin; the typology is a hypothesis for YouTube and Wikipedia, not a law.
- *"Different metrics, different instruments."* Facebook is a censored CrowdTangle sample of "tracked activity"; Instagram is "a"-matching activity through an apparatus validated on planted censoring worlds (MS §2z-cx); Reddit is a census of karma. The typology could be an artifact of instrument rather than platform. The R19 like-for-like cut addresses dates and length, not metric. The YouTube and Wikipedia protocols must include an item-versus-engagement decomposition where the data allow it (REPORT §6, T2).
- *"Feeds reverse; communities persist. Isn't negative ρ on Facebook just passing swings?"* Yes, and that is the point: on feeds the passing swing dominates year-apart changes; on Reddit a slower component overrides it. Both Reddit ladders show the decline-run excess that the sign-preserving permutation null fully explains (comments r₂ observed 1.328 against permuted 1.360, `round2a_diagnostics.json` D2), so the memory is in the *distribution* of persistent drifts, not in a hidden decline state.
- *"Two platforms per type cannot establish a typology."* Agreed. The paper should present it as a measured contrast with a registered prediction, not as a classification.

---

### Insight 4. On community platforms declines persist and gains fade, and this asymmetry is the one departure from random growth that no calibrated symmetric model reproduces

**The claim.** Homogeneous random growth, the null that explains the ladder's stability and the turnover profile, predicts that both big gains and big losses partially reverse next year. On Reddit they do not behave alike. A community in the bottom tenth of this year's changes keeps falling next year; one in the top tenth falls back. The asymmetry statistic D (the persistence of the biggest fallers minus that of the biggest risers) is positive and banded on both Reddit ladders, roughly zero on Facebook, and negative on Instagram. It is this asymmetric decline, concentrated in participation, that pulled the Reddit head's share down by a third in three years while the ladder's shape held.

**Why it matters.** It is the program's strongest candidate for a discovery rather than a confirmation of random-growth theory. It separates two kinds of hierarchy dynamics that look identical in a snapshot: one where the top is refreshed by symmetric churn, and one where the incumbents are bleeding out through persistent decline. And it has a plain behavioural reading that the record states as a hypothesis: gains in attention arrive as boosts that fade; losses last.

**Evidence nuggets.**

*The asymmetry, banded* (MS §2z-ds R17-A; champion JSON `emp` and cluster CIs):

| Ladder | D = p_fall − p_rise | p_fall | p_rise | Homogeneous world | Reading |
|---|---|---|---|---|---|
| Reddit submissions | +0.222 [0.182, 0.266] | +0.240 | +0.018 | −0.069 | declines persist about 3× as strongly as gains, relative to null |
| Reddit comments | +0.132 [0.109, 0.155] | +0.158 | +0.026 | −0.045 | positive at every origin, early and late |
| Facebook | +0.031 [−0.013, +0.079] | −0.111 | −0.142 | | crosses zero |
| Instagram | −0.087 [−0.122, −0.050] | −0.081 | +0.006 | | opposite sign: the biggest falls reverse more than the biggest rises |

By stratum on submissions: −0.004 at the head, +0.207 and +0.239 below it. The asymmetry lives below the head (MS §2z-ds). It is present in item counts too: +0.098 and +0.095 (MS §2z-ds R17-B3).

*What reproduces it and what does not* (MS §2z-ds, §2z-dv; champion JSON):

| Model | Submissions D | Comments D | Verdict |
|---|---|---|---|
| Homogeneous random growth (matched) | −0.069 | −0.045 | wrong sign |
| Fixed growth differences (heterogeneous types), jointly calibrated | −0.074 | −0.035 | wrong sign; rejected on both ladders once its objective is calibrated |
| Skewed decline state (a quarter of communities) | +0.030 | +0.125 | right sign, little persistence |
| Fading boosts on fixed differences | +0.06 to +0.12 | | accounts for the gains half, not the declines half |
| Champion S2 (12-scalar symmetric core) | −0.041 | −0.021 | wrong sign |
| Champion S3 (fading surges + persistent drift) | +0.163 [0.136, 0.190] | +0.161 [0.149, 0.178] | right sign and size, out of moment |

*Out of period.* Fitted on 2019 to 2020 only and rolled forward, the asymmetric model gives D of +0.200 [0.171, 0.223] on submissions against an observed +0.133, and +0.064 [0.047, 0.083] on comments against +0.123; the symmetric core gives −0.040 and −0.034 (champion JSON, `oop_2019_20_to_2021_22`).

*The head's fall, in names* (`out_head_named.txt`; MS §2z-dj R5): the 2019 submissions head (top 78) held 50.2% of the top 5,000's karma in 2019 and those same communities held 25.0% in 2022; three quarters of them lost share; the ten largest losers carried 66% of the loss; newcomers restored 36% of it (46% on comments). Persistent decliners (the bottom fifth of the prior year's change) slide fastest in the data (0.0077 and 0.0048 per week) and slowest in every world without persistence; they carry 39 to 60% of the slide's excess over random growth (MS §2z-dk R10).

**Case study.** On submissions, r/memes went from 7.0% of head karma in 2019 to 1.8% in 2022, r/dankmemes from 5.6% to 0.8%, r/aww from 2.1% to 0.7%, r/funny from 2.0% to 0.7%. These were not single bad years but multi-year slides. The risers tell the other half: r/MadeMeSmile went from 0.3% to 1.2%, r/nextfuckinglevel from 0.3% to 0.9%, r/Unexpected from 0.3% to 0.8% (`out_head_named.txt`). On comments r/AmItheAsshole doubled from 1.7% to 3.3%. The hook-shaped decile curve says what happens to the very biggest risers: they fall back. The data's mean next-year change by decile of this year's change runs from −0.216 (bottom decile) up to +0.107 at the ninth decile and then drops to +0.049 at the top (champion JSON, `emp.dec_y`, comments). A symmetric model gives a monotone downward line from +0.084 to −0.058, the wrong sign throughout.

**Slide-ready figure.** *"The hook."* Horizontal axis: decile of a community's change over year one (demeaned within permanent-rank stratum). Vertical axis: its mean change over year two, with a 13-week gap. Three series on each Reddit ladder: data with cluster-bootstrap bars; homogeneous random growth (gently downward, crossing zero near the middle); the asymmetric model (tracking the data, including the fall-back at the top decile). Second panel: head share by year, 2019 to 2022, stacked into "2019 names" and "newcomers", for submissions (51% to 35%) and comments (61% to 50%) (MS §2z-cw; `out_head_named.txt`). Punchline: the bottom decile sits far below any symmetric model; the top decile does not rise; the hierarchy's shape held while its 2019 members lost half their share.

**Skeptical audit.**

- *"Block averaging alone creates momentum."* True (Working 1960), and the program addressed it: with disjoint supports and a half-year gap, persistence is still +0.14 on both Reddit ladders against −0.005 for a world without it (`PROGRAM_STATE.md`, §2z-df). All D statistics are gapped.
- *"The 2020 surge and the July 2021 capture change."* Persistence holds when either is excluded, never both at once (MS §2z-di); none of the head's fall sits at the archive's file boundaries, the capture audit finds a 1% within-file gradient, and banned or collapsed communities do not matter (MS §2z-dq). Excluding both is pre-registered as P5 on the sealed bridge.
- *"Isn't this just heterogeneous growth, which is well known?"* Fixed growth differences do reproduce the *persistence* (+0.15 against +0.17; MS §2z-dq), but they give the asymmetry the wrong sign, and once their own objective is calibrated the form is rejected on both ladders (MS §2z-ds R17-D). The asymmetry is the departure, not persistence as such.
- *"The asymmetric model is a description, not a mechanism."* Correct. Fading positive surges plus a symmetric persistent drift is a two-component account that was identified from third and fifth cumulants and gapped covariances without using D; its success on D is out of moment. It says *what kind* of process is present (transient gains, lasting changes of drift) and not *why* participation declines persist. The decline-state hypothesis was tested and killed (MS §2z-dy D2).
- *"Does it generalize?"* Facebook's D crosses zero; Instagram's is negative. On the evidence the asymmetry is a community-platform phenomenon, not a universal of attention. P8 on the bridge protocol tests it on item counts out of sample (MS §2z-ds).
- *"Residuals."* The model's decline runs (1.14 and 1.13) and leverage (0.87) still fall short of the data's (1.28, 1.25; 1.11, 1.13) (champion JSON), pointing to a modest negatively skewed tail in persistent decline that the symmetric drift does not capture (REPORT §5). And neither model forecasts the 2019-to-2022 head-share fall from 2019 to 2020 data (symmetric core 0.566 against observed 0.356 on submissions). The paper should claim explanation and counterfactual, not forecasting of the head's level.

---

### Insight 5. Movement is carried by rare events: a few permanent jumps and fading surges account for a third to a half of lasting variance, which makes turnover a collective phenomenon and sets the ceiling on forecasting individual fortunes

**The claim.** The typical community or page in a typical week barely moves. The ladder's churn comes from a small number of large, mostly permanent shifts in attention, arriving at roughly one or two per hundred entity-weeks, together with right-skewed surges that decay over about a year. Because a rank boundary is crossed when a *neighbour* jumps, turnover and displacement are properties of the crowd, not of the individual. Individual trajectories are forecastable, but only modestly, and the gains come from knowing each entity's own volatility rather than from predicting direction.

**Why it matters.** It explains why "average movement" under-forecasts both lock-in and departure, why models that match typical movement lose the crossings, and why the attention economy feels simultaneously stable and capricious. It also tells platform researchers where to look for causes: in the rare events, not in the weekly drift.

**Evidence nuggets.**

*The signature of rare permanent jumps* (`fable_v2/FABLE_REPORT.md` §2.1, diagnostic D1): the ratio of the variance of h-week changes to its robust counterpart (IQR/1.349)² is 1.5 to 4.3 and flat in h through 13 weeks on every platform (submissions band 0: 2.03, 2.05, 1.96, 1.96, 1.95 for h = 1, 2, 4, 8, 13, falling to 1.46 at 52). An i.i.d. fat-tailed weekly step would decay as 1/h by the central limit theorem; a compound-Poisson jump process at a rate λ with λh ≪ 1 gives exactly this plateau. The implied jump variance is 30 to 55% of lasting variance in the body of every ladder, about zero at Facebook's head.

*Turnover is collective* (`FABLE_REPORT.md` §2.2, Track A): re-estimating the model to match *typical* movement alone fixed individual forecasts and cut the submissions gate error from 0.263 to 0.167, but halved departure rates everywhere (Facebook 0.044 to 0.023 against an observed 0.033; comments 0.018 to 0.006 against 0.016). Restoring the rare jumps as an explicit process recovered them. The champion model carries this split: a robust diffusive core plus rare Gaussian jumps at 0.02 per week (MS §2z-ea).

*Where the skew lives* (`FABLE_REPORT.md` §2.4; `OPUS_R8_REPORT.md` §1.1): the top 0.5% of increments carry 57 to 71% of the third cumulant and 79 to 91% of the fifth. A bounded tail-asymmetry statistic A(q) is positive on every panel, and on Reddit the fitted surge model reproduces it at the far tail (comments, 13 weeks: A(4) 0.0041 against 0.0042; A(6) 0.0019 against 0.0018).

*Two time scales of passing movement* (MS §2z-eb §1): every platform's variogram is two-timescale, a fast 1- to 2-week bounce (φ ≈ 0.35) plus a 1- to 3-month wave (φ 0.84 to 0.93). A single extra scalar fits every lag from 1 to 52 weeks within 0.6%; it was rejected for the model because it lost long-horizon forecast accuracy, but the empirical fact stands.

*Forecasting individual entities: what is achievable* (REPORT §10; MS §2z-dy §6; champion coverage from MS §2z-ea):

| Target | Result | Baseline beaten |
|---|---|---|
| Calendar-aligned point forecast of log activity, 1 to 52 weeks | beats no-change and a train-tuned exponential smoother in 16 of 17 panel-horizon cells | |
| Coarsened log-rank CRPS | 6 to 35% better than a rank-bin climatology in 17 of 17 cells | |
| 90% predictive intervals | coverage 0.88 to 0.91 on Facebook, Instagram, comments; 0.92 to 0.94 on submissions | |
| Head audience-share shift, 52 weeks | correlation +0.67 (comments), +0.81 (submissions, asymmetric model) | zero-shift and smoother |
| Entity's own volatility estimate vs its future absolute change | correlation 0.24 to 0.38 out to 52 weeks (`stage1_parsimony_predict_results.json`, P1.6) | |
| Split-half persistence of entity volatility | Spearman 0.62 to 0.68 on all four platforms | |

*Gate v1, the program's adoption criterion (pooled displacement error, lower is better; MS §2z-ea):*

| Panel | Persistence baseline | Previous model (Model A) | Champion symmetric | Champion asymmetric |
|---|---|---|---|---|
| Facebook | 0.147 | 0.103 | 0.089 | 0.091 |
| Instagram | 0.869 | 0.257 | 0.306 | 0.304 |
| Reddit comments | 0.158 | 0.123 | 0.113 (5 of 5 splits) | 0.124 |
| Reddit submissions | 0.165 | 0.188 | 0.178 | 0.198 |

**Case study.** The 2021 mid-month steps in Reddit's head ladder are traceable to a few communities surging at once: r/wallstreetbets together with a cryptocurrency community on 15 February, and the same cryptocurrency community with r/AskReddit and a gaming community on 15 May (MS §2z-ds R17-B; only r/wallstreetbets and r/AskReddit are named in the permitted file). Surge communities that entered the head at their peak slowed the head's fall rather than drove it. r/place, an event community, held rank 1 on submissions for two weeks in 212 (`out_head_named.txt`): a surge large enough to displace r/memes at the very top, and gone. These are the events the variance budget is made of.

**Slide-ready figure.** *"The movement is in the jumps."* Horizontal axis: horizon h in weeks, log scale from 1 to 52. Vertical axis: variance of h-week changes divided by robust variance (IQR/1.349)², one line per platform for the body of the ladder. Reference curves: 1.0 (Gaussian), a 1/h decay from the observed lag-1 value (i.i.d. fat tails), and the flat plateau a rare-jump process predicts. Inset bar chart: departure rate in data, in the model matched to typical movement only, and in the model with jumps restored, for Facebook and comments. Punchline: the data sit on the plateau, not the decay; take the jumps out and half the departures vanish.

**Skeptical audit.**

- *"The jump rate is a convention."* It is: 0.01 to 0.02 per week was fixed from the plateau's decline by week 52 before any score was seen, and five per-panel estimators were unstable (`FABLE_REPORT.md` §6.2). The jump variance is also understated by 0.4 to 0.6× when λ·13 is not small. The *existence* of the plateau is a measurement; its rate is not yet identified.
- *"Jumps in the wrong place."* The inherited rank law puts jumps at Facebook's head, where the measured gap is about zero, inflating top-10 turnover in the opt-in variant (`FABLE_REPORT.md` §6.2 item 3). The champion caps this but does not estimate it.
- *"Passing tails are still too light."* The data's one-week variance-to-robust ratio is 1.8 to 4.3; the model's bounded innovation pool gives 1.4 to 1.6 (`FABLE_REPORT.md` §6.2 item 4). The model under-predicts extreme single weeks by construction. This is also what protects simulated head shares from blowing up; the trade-off is explicit.
- *"The forecast gains are small."* In absolute terms, yes. The honest statement is that individual attention is weakly predictable at horizons beyond a month, that the predictable part is mostly each entity's own volatility and the slow balance of the ladder, and that no model in the program forecasts the Reddit head's secular fall (Insight 4).
- *"Instagram's gate number."* The Instagram result is dominated by a near-zero moment at the floor (`FABLE_REPORT.md` §6.2 item 5); its displacement medians are within one rank of the data's. Report the moment decomposition, not the headline number.

---

## 3. What did not survive, and should not be re-claimed

A fair paper is defined partly by what it declines to say. The record is unusually explicit here; the following were proposed as findings and withdrawn.

- **"Flattening is a discovery."** It is a state, not a mechanism: c/s̄ = S*/S (MS §2z-dj).
- **"Size-blindness exposes the top."** The top turns over fastest because the head is flattest, shown in 20-seed calibrated worlds (MS §2z-dj R7).
- **The raw size-variance exponent as a comparison with firms.** The estimator reads 0.062 for a planted zero (MS §2z-dj R7).
- **"Leaders lose ground."** Killed by its planted method check; the within-term estimator is biased down by about the planted drift (MS §2z-dc §2).
- **A latent "decline state."** Fully explained by a sign-preserving permutation null; the mixed third moment is near zero (MS §2z-dy D2; `round2a_diagnostics.json`).
- **"Durability is a large separation of time scales."** Over ten years the head's shape follows a step in its decline with a time constant 1.5 times membership turnover (6.6 to 6.9 years against 4.3 to 4.6), and the long relaxation times that homogeneous growth gives (13 to 31 years) are generic to that theory (MS §2z-ds R17-C; §2z-dl). Durability is the balance, not slowness.
- **"Instagram has zero drift" and "surges decay universally at 26 weeks."** The first is unidentified at 52 weeks; the second was a grid ceiling (MS §2z-dy §2).
- **Superior forecasts of the ladder's shape.** On submissions the rate law forecasts no better than repeating the ladder's last change; the claim is explanation and counterfactual (MS §2z-co via `PROGRAM_STATE.md`).

Two further cautions belong in any discussion section. The question and its qualitative answer precede this program in the lead author's *The Internet Trap*, chapter 5, which proposed that churn produces and maintains the power law of web traffic and found there a *strong* size dependence and a *stable* top ten; both differ from Reddit and must be cited and contrasted (MS §2z-dl). And the referee rounds recorded in the file put the manuscript's ceiling at about 7 of 10 on development data alone (MS §2z-du); the record's own reading is that the ceiling is evidence, not prose (MS §2z-dw).

---

## 4. The paper's spine

The five insights are one argument, not five.

1. **Stable ladders, churning names.** Attention hierarchies on every platform studied hold their shape while the occupants change constantly. The two facts are reconciled by a quantitative balance: crossings at any rank arrive at σ²/(2S) and offset the incumbents' slide (Insight 1).
2. **Why the top is not safe.** Nothing damps volatility with size, because a community's attention moves as a unit rather than as a portfolio; with the head also the flattest part of the ladder, the leaders change places fastest (Insight 2).
3. **What the balance does not fix.** The same few constants hold the ladder on feeds and communities alike, but memory differs: feeds reverse, communities persist, and the channel differs with it (engagement per item on feeds, participation on communities) (Insight 3).
4. **The one real departure.** On community platforms persistent decline, not symmetric churn, pulled the leaders' share down by a third in three years: declines last, gains fade (Insight 4).
5. **What moves and what can be known.** The movement is in rare events, turnover is collective, and individual fortunes are only modestly forecastable; the forecastable part is the balance and each entity's own volatility (Insight 5).

A title faithful to this spine would carry "turnover" and "random growth" and would not carry "lock-in" or "durable." The record's latest owner-chosen title, "Turnover within digital platforms closely matches random growth models" (MS §2z-dv), fits Insights 1 to 3 and 5; Insight 4 is the qualifier that makes it a paper rather than a confirmation.

---

## 5. Claim boundary: established on development data versus awaiting confirmation

**Established on the four DEVELOPMENT ladders (in-sample, exploratory tier, with bands and 20 seeds where the head is involved):**

| Claim | Where it holds | Where it does not or is untested |
|---|---|---|
| Crossing balance σ²/(2S) | comments every rank; Facebook K/16 to K; Instagram K/16 to K; submissions body | submissions ranks 300 to 600 (0.61 to 0.72); submissions head unmeasurable |
| Top turns over fastest; no size protection | Facebook, both Reddit ladders | Instagram's turnover profile is flat |
| Feed vs community typology | Facebook vs Reddit, like for like at Facebook's dates | Instagram drift unidentified; one platform per type |
| Asymmetry D > 0, declines persist | both Reddit ladders, every origin, banded; out of period 2021–22 | Facebook crosses zero; Instagram negative |
| Rare-jump plateau; collective turnover | all four platforms | jump rate a convention; jump rank-law not estimated |
| Common 12-scalar model reproduces structure and beats persistence on movement | Facebook, Instagram, comments (5 of 5 splits) | submissions at par with persistence (0.178 vs 0.165) |

**Awaiting pre-registered confirmation (none begun; all data currently untouched or sealed, `EXPOSURE_LEDGER.md`):**

| Held-out data | Status | What it tests |
|---|---|---|
| Reddit bridge, comments and submissions, 2023-01 to 2024-06 (WD drive) | **SEALED**; source changes from Pushshift to Arctic Shift in 2023-04 and in score re-retrieval in 2023-11 require forensics before any panel | P5 persistence with both confounders excluded; P6 size–variance exponent; P7 rolling-origin movement gate; P8 asymmetry on item counts (draft protocol v3.2, not adopted; MS §2z-ds) |
| Wikipedia pageviews, 2025-01 (T9) | **EXPOSURE UNKNOWN**; audit required | T1 universal constants (φ in [0.75, 0.96], s_vol in [0.55, 0.90]); T2 event-driven feed signature (strong surges, small drift); T3 structure; T4 and T5 movement (REPORT §6) |
| YouTube | **not in the ledger**; not acquired | T2: does a creator feed show the broadcast signature (engagement per item dominant, no persistent drift)? |

The REPORT's recommended protocol (§6; MS §2z-ea) freezes three arms before any contact: the 12-scalar symmetric core as primary, the 14- to 16-scalar asymmetric comparator, and the 11-scalar pure-diffusion ablation. Nothing in this synthesis should be read as a prediction for those datasets beyond what those protocols register.

**Three boundaries that should appear in the paper's own words.**

- The balance is a test of level-space movement and a rejection of rank exchange; it does not select a mechanism (MS §2z-da).
- The asymmetric model is identified from moments that do not include the asymmetry, and it reproduces the asymmetry; it is nonetheless a description of the kind of process present, not a causal account of why participation declines persist.
- No model in the program forecasts the Reddit head's secular fall from earlier data. The paper's offer is explanation and counterfactual, not superior prediction of concentration.

---

## 6. Provenance appendix

Files read for this synthesis, all under `llm_fitting/` unless noted:

- `MODEL_STATUS.md`: §2z-dx to §2z-eb (Rounds 1 to 9); §2z-cm, §2z-cr, §2z-ct, §2z-cw, §2z-cx, §2z-cy, §2z-dc, §2z-dg, §2z-dj, §2z-dk, §2z-dl, §2z-ds, §2z-dv (earlier substantive findings).
- `PROGRAM_STATE.md` (full), `EXPOSURE_LEDGER.md` (status tables and the sealed-folder rule).
- `runs/2026-11-25_common_model/REPORT.md` (cross-platform atlas, Rounds 1 to 9 summary).
- `runs/2026-11-25_common_model/stage1_asymmetry_results.json`, `stage1_parsimony_predict_results.json`, `round2a_diagnostics.json`.
- `runs/2026-11-25_common_model/round6_meta/final_bench/candidate_gold_benchmark_results.json` (champion parameters, Goal 1 statistics, out-of-period test).
- `runs/2026-11-25_common_model/astra_v2/ASTRA_REPORT.md`, `fable_v2/FABLE_REPORT.md`, `astra_v3/ASTRA_R7_REPORT.md`, `opus_r8/OPUS_R8_REPORT.md`.
- `common_rankdiff.py` (model header only).
- `runs/2026-10-18_pnas_push/out_head_named.txt` (permitted Reddit community names).

Not opened: the two synthesis documents and the substantive-figures folder named in the brief; any path under `/Volumes/T9`, the WD drive, the Reddit bridge, Wikipedia, or YouTube.
