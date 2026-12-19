# How a restless hierarchy works: five cross-platform insights about digital attention

*An independent synthesis of the rank-diffusion program's development record (Rounds 1–9 and the cross-platform measurements before them). Prepared 2026-11-27.*

> **Status of everything below.** All evidence comes from the four DEVELOPMENT ladders, which have already been seen. Those are Facebook pages (Era A, `facebook_a`), Instagram accounts (only through the §2z-c censoring apparatus, `instagram_hm`), Reddit communities by comment activity (`reddit_comments_ext`) and Reddit communities by submission activity (`reddit_submissions_long`). Nothing here has been confirmed on held-out data. The Reddit 2023–24 archive is SEALED, Wikipedia's exposure is unknown, and YouTube is not in the ledger (REPORT.md §6). No Facebook page or Instagram account is named. The Reddit communities named below are taken from `runs/2026-10-18_pnas_push/out_head_named.txt`, which the owner permitted (MODEL_STATUS §2z-dh §10). Every number carries its source. "Post hoc" marks results whose form was chosen after seeing the data.

---

## 0. The argument in one paragraph

Online attention looks like an aristocracy. A few pages, accounts and communities hold a large share of it, and the curve of size against rank looks much the same from one year to the next. The record says the stability belongs to the **shape**, not to the **occupants**.

1. **The shape is held up by constant flow.** Each entity's lasting level of attention wanders. Incumbents slide on average. At every rank boundary, outsiders cross in at the rate that lasting volatility over the local steepness of the ladder predicts. This holds on Facebook pages, on Instagram accounts and on Reddit comments.
2. **Size buys almost no safety.** Volatility barely falls with size, and a community's attention moves as one block, not as a diversified portfolio of posts. The ladder is flattest at the top, so the top turns over fastest.
3. **On community platforms, gains fade and losses last.** Large declines continue; large gains mostly do not.
4. **Platforms run on different engines.** On broadcast feeds, fortunes move with how each post performs, and changes revert. On communities, fortunes move with how many people take part, and changes persist.
5. **Concentration is not a fixed property of a platform.** On Reddit in 2019–22 the head lost about a third of its share, mostly through the leaders' own decline. Measured movement accounts for that loss after the fact, but no stationary model forecast it.

---

## 1. A five-minute mental model

**The ladder.** Rank every entity by its activity in a period and plot log activity against log rank. The local steepness of that curve at rank *k* is the slope *S_k*: how much log activity you lose per unit of log rank. On Reddit the ladder is flattest at the top, with *S* of 0.8–1.0 at the head against 1.5–2.1 deep in the ladder (MODEL_STATUS §2z-dg A1). Facebook's runs from 0.65 at rank 55 to 1.61 at rank 3,500 (§2z-ct).

**Three kinds of movement.** An entity's weekly log activity is the sum of three parts:
- a **lasting level**, which wanders like a random walk (variance σ² per unit time);
- a **passing swing**, which decays: half-lives of about 4–10 weeks on every platform (persistence φ of 0.84–0.93; REPORT.md §3), plus a faster bounce of a week or two (REPORT.md §14);
- **weekly noise**.

**The slide and the crossings.** Follow a fixed cohort of incumbents. Measured against the top-K reference, its average log activity drifts down at a rate s̄: the slide. Random movement meanwhile keeps sorting the lucky across every rank boundary. That sorting raises the level of whoever holds the top *k* at a rate σ²/(2S). For the shape to hold still, the two must balance, which gives a steady-state steepness **S\* = σ²/(2s̄)**. Volatility creates inequality and the slide caps it.

**Permanent rank.** Entities are grouped by their rank averaged over the whole window, with absences counted as rank floors. Grouping by current rank picks out entities that just had a lucky week and manufactures false reversion; permanent rank avoids that.

**The shared grammar (four ladders, identical code).**

| Feature | Facebook | Instagram | Comments | Submissions | Source |
|---|---:|---:|---:|---:|---|
| Passing persistence φ | 0.84 | 0.93 | 0.93 | 0.89 | REPORT §3 (S2) |
| Spread of entity volatility *s_vol* (SD of log variance) | 0.745 | 0.759 | 0.692 | 0.718 | REPORT §3; count-noise placebo gives 0.00–0.04 (§2z-dy D3) |
| Weekly observation noise σ_obs at rank K | 0.49 | 0.84 | 0.29–0.30 | 0.29–0.30 | REPORT §3 |
| Permanent weekly exit rate λ_exit | 0.0004 | 0.0001 | 0.0003 | 0.0001 | REPORT §3 |
| Size exponent β of lasting volatility (S2 fit) | +0.076 | +0.142 | +0.067 | +0.024 | REPORT §3 |

Two further regularities are younger and less settled:
- **Rare permanent jolts.** Within a rank band, the ratio of mean-square change to a robust (IQR) scale is 1.5–4.3 and stays flat for horizons of 1–13 weeks. On submissions band 0 it reads 2.03, 2.05, 1.96, 1.96 and 1.95 at *h* = 1, 2, 4, 8 and 13. A flat ratio is the signature of rare permanent jumps, not of fat-tailed weekly noise, which would decay like 1/*h*. The Round 5 pass puts them at 30–55% of lasting variance in the body of every ladder and about zero at Facebook's head (FABLE_REPORT §2.1). The jump rate is a cross-platform convention, not an estimate per panel (§2z-dz).
- **Entity volatility is mostly short-run temperament.** Volatile entities stay volatile (split-half Spearman 0.62–0.68; §2z-dx P1.5). But the high-to-low contrast is 2.85–3.85 in one-week variance and only 0.58–1.20 in fitted lasting variance (ASTRA_REPORT §2).

**One model for all four.** The Round 6 champion (`common_rankdiff.py`, `scale_moment="meta"`) describes every ladder with 11–12 scalars taken from declared moments, against about 500 knot-level parameters in the older Model A / RDM (REPORT.md §1, §3). It reproduces the boundary ratio at 0.993–1.015 on all four (§2z-ea). It beats the persistence baseline on the frozen movement gate on three of four ladders:

| Ladder | Common-S2 | Persistence baseline |
|---|---:|---:|
| Facebook | 0.089 | 0.147 |
| Instagram | 0.306 | 0.869 |
| Comments | 0.113 | 0.158 |
| Submissions | 0.178 (loses) | 0.165 |

I use the model below only where it shows something about the phenomenon.

---

## 2. The four ladders

| Ladder | Unit | Activity metric | Weeks | Universe K | Notes |
|---|---|---|---:|---:|---|
| `facebook_a` | Facebook pages | interactions (CrowdTangle aggregates) | 86 (from 2020-12-28; §2z-dv R19) | 3,500 | cutdown file, Era A only |
| `instagram_hm` | Instagram accounts | totals through the §2z-c censoring apparatus | 52 | 10,000 | the raw panels are a negative control |
| `reddit_comments_ext` | subreddits | comment activity (karma; §2z-dc limits) | 213 (2019–22) | 12,500 | |
| `reddit_submissions_long` | subreddits | submission activity (karma) | 212 (2019–22) | 5,000 | one damaged week is flagged (§2z-cb) |

Statistics are taken over blocks whose length is set by panel length (`round3_gold_benchmark.py` config): 26 weeks for Facebook, 13 for Instagram, 52 for Reddit. Raw turnover numbers are therefore per half-year, per quarter or per year respectively. Like-for-like cross-platform comparisons use R19 (§2z-dv), which cuts Reddit to Facebook's 86 weeks and dates.

---

## 3. The five insights

### Insight 1 — The hierarchy is a flow, not a roster

**Claim.** The stable rank-size structure of online attention is a moving balance. The members turn over constantly and the shape survives. At every rank, the steepness is what the balance of lasting volatility against incumbents' slide predicts. Leaders leave by being overtaken, not by dying.

**Why it matters.** The usual picture of concentrated attention (winners lock in, the rich get richer) implies a stable cast. The data show a stable *profile* recast continuously. Concentration is then a property of the dynamics, not of particular winners.

**Evidence nuggets**

*1a. Same shape, new faces: Facebook, 86 weeks* (R6 gold JSON, `emp`; log-activity height of rank *k* above rank K, by half-year block):

| Rank *k* | Height in blocks 1 / 2 / 3 | Share of the top-*k* replaced each half-year |
|---|---|---:|
| 54 (K/64) | 4.04 / 3.88 / 4.00 | 31% |
| 218 (K/16) | 2.92 / 2.91 / 2.98 | 26% |
| 875 (K/4) | 1.68 / 1.66 / 1.67 | 24% |

Facebook's head share (top 54 of the top 3,500) by block is 0.239, 0.222 and 0.229.

*1b. The crossing law holds at every rank.* The table compares measured crossings with σ²/(2S) predicted from independently measured lasting variance:

| Ladder or world | Measured ÷ predicted | Status | Source |
|---|---|---|---|
| Reddit comments, K/64…K | 0.98–1.22 (7 of 7 cut-offs); second estimator 0.85–1.01 (7 of 7); start-by-start correlation 0.94 (post hoc) | measurement with predictions | §2z-cm, §2z-co |
| Facebook pages, K/16…K | 0.77–1.17 (5 of 5); crossing rates 1.5–2 times Reddit's, and the theory tracks the difference | registered | §2z-ct |
| Instagram (apparatus), K/16…K | 0.94–1.12 (5 of 5) | registered | §2z-cx |
| Reddit submissions | body 0.7–0.8; 0.61–0.72 at ranks ≈300–600; 1.04 on the universe frame against 0.80 on the full panel; head unmeasurable | shortfall | §2z-co, §2z-cu/cv, §2z-ds |
| Null: random rank displacement | 2.4–3.6 | planted | §2z-cv |
| Null: calibrated jumps to random ranks | 1.56 (1.47–1.62) | planted, excluded | §2z-dc |
| Null: fixed-ladder log-rank diffusion | 1.05 (1.01–1.11) | planted, not excluded | §2z-dc |
| Out of time (early volatility predicts later crossings) | comments 0.944 (pass); submissions 0.617 (fail) | | §2z-dc |

*1c. Exit is by crossing, not death* (R6 gold `emp`; established cohort = permanent rank ≤ K/2):

| | Facebook | Instagram | Comments | Submissions |
|---|---:|---:|---:|---:|
| Crosses immediately below K, still observed | 95.7% | 76.2% | 98.9% | 99.2% |
| Absent, returns within 13 weeks | 3.7% | 21.8% | 0.6% | 0.7% |
| Terminal | 0.5% | 2.0% | 0.5% | 0.1% |

*1d. Turnover at every scale follows from churn and slope* (§2z-dg A1, **post hoc** form). The turnover of the top *k* matches *v_k + (1 − v_k)·E[1 − e^(−D⁺/S_k)]* in all 48 cells: ratios 0.82–1.18, median 0.98. Here *v_k* is the outright-loss term and *D⁺* a member's downward move. The intuition: on a log-linear ladder, a member at a random position in the top *k* drops out when its downward move, measured in log rank (*D⁺/S*), exceeds its log-distance from the boundary.

*1e. Where the hierarchy comes from.* In the model's lasting core started from perfect equality, the hierarchy forms within about a decade, with steepness σ²/(2·slide) within 4% (submissions) and 10% (comments) (§2z-dg A3). In the 30-year counterfactuals it collapses without volatility and steepens without limit without the slide (§2z-dj). Two years with churn or slide switched off move the head only 0.03–0.26 log units, against a span of 3–4 (§2z-dg A3).

*1f. Rank changes are collective.* Fitting only the typical entity's movement (Round 5's Track A) roughly halved departure rates on every panel (Facebook 0.044 → 0.023 against 0.033 in the data; Comments 0.018 → 0.006 against 0.016). An entity is displaced when neighbours cross it, and rare jumpers cross many ranks (FABLE_REPORT §2.2).

**Figure 1 (main text): "A stable shape built from constant replacement".**
- *Panel A:* x = log rank (K/64 to K); y = log activity above rank K. One thin line per block for Facebook (three half-years) and Reddit comments (four years), with a strip below showing the share of each block's top *k* still present in the next. Punchline: the curves nearly coincide while a quarter to a third of the occupants change.
- *Panel B:* x = rank cut-off (log scale); y = measured crossings ÷ σ²/(2S) (log scale), one colour per platform with 5–95% whiskers. A grey band at 0.8–1.25; dashed grey lines for the random-displacement world (2.4–3.6) and the random-rank-jump world (1.56). Punchline: the data sit on 1; rank shuffles do not.

**Referee audit**

- *"The boundary test is close to an identity for any diffusion in levels."* Largely right. The program says so itself (theory note §8; §2z-da: it "establishes level-space movement and rejects rank exchange; it does not pick a mechanism"). The content lies in two places. First, σ² and the slide are measured independently and out of time on comments (0.944). Second, rank-only dynamics fail the same test (2.4–3.6). But fixed-ladder log-rank diffusion passes (1.05), so present the ratio as an instrument, not a discovery.
- *"This is Gibrat, Zipf and stochastic portfolio theory."* Yes. The stationary form is Fernholz's gap identity (PROGRAM_STATE, §2z-cm theory note), the displacement law appears in Gomez (2023) (§2z-db), and the qualitative answer precedes the paper in the lead author's *The Internet Trap*, ch. 5 (§2z-dl). The owner frames durability as a property of homogeneous random growth, without claiming novelty (§2z-dm). The new parts are the predicted-crossing test by rank on fixed cohorts, its replication across three platforms, and its use for attention.
- *"Durability means a slow transition, not a balance."* Not here. After a step in decline the model's head shape moves with a time constant of 6.6–6.9 years, 1.5 times membership turnover (§2z-ds), so there is no large separation of time scales.
- *Genuine limits.*
  - Submissions crosses only 61–80% of prediction in the body, and its head cannot be measured.
  - Facebook has 86 weeks and one start; Instagram goes only through the censoring apparatus.
  - "Stable" is relative: Reddit's head flattened (Insight 5).

---

### Insight 2 — Size buys almost no safety; the top is the most contested place

**Claim.** Large attention-holders are nearly as volatile as small ones, far more so than firms. A community's attention moves as one block and gains nothing from the number of items it produces. And because the ladder is flattest at the top, the same-sized move reorders leaders more than anyone else: the head turns over fastest.

**Why it matters.** It contradicts the intuition, and the older evidence of *The Internet Trap* ch. 5 (steep size dependence, a stable top ten; §2z-dl), that being big insulates you. For platform governance it means concentration at the top does not imply a fixed set of gatekeepers.

**Evidence nuggets**

*2a. Weak size dependence.*
- Lasting volatility exponent β, where sd(change) ∝ size^(−β): 0.05 on submissions, 0.06–0.13 on comments, 0.02 for Facebook's two-step estimate (§2z-dj).
- The comments value of about 0.13 is close to unbiased; the submissions value cannot be detected (§2z-dq).
- Firms show about 0.15–0.2 (§2z-dc).
- Over comments' 650-fold range of activity, a firm-like β = 0.2 would cut the SD 3.7-fold. It falls 1.6-fold (§2z-dc).

*2b. A unit, not a portfolio* (§2z-dc P). Independent items would make engagement per item steady at large sizes, with an exponent γ = 0.5. Measured γ for engagement per item is 0.042 on comments, 0.120 on submissions and 0.072 on Facebook (wide interval). Engagement per comment moves about 12–15% a year at every size.

*2c. Turnover is highest at the top* (R6 gold `emp`; share of the top-*k* replaced per block):

| Cut-off | Facebook (per half-year) | Instagram (per quarter) | Comments (per year) | Submissions (per year) |
|---|---:|---:|---:|---:|
| top 10 | **0.350** | 0.267 | **0.267** | **0.300** |
| K/64 | 0.315 | 0.263 | 0.209 | 0.180 |
| K/16 | 0.259 | 0.313 | 0.187 | 0.189 |
| K/4 | 0.237 | 0.295 | 0.162 | 0.162 |
| K/2 | 0.205 | 0.288 | 0.154 | 0.153 |

The mechanism (§2z-dg A1): the mean downward move at the boundary is flat across scale (0.25–0.40), while *S* rises down the ladder. Running the same dynamics on the data's ladder adds +0.06 (0.03–0.09) to head turnover relative to the body (§2z-dk R9).

*2d. Who holds the single top seat* (R6 gold `emp`; `out_head_named.txt`):

| | Facebook | Instagram | Comments | Submissions |
|---|---:|---:|---:|---:|
| Weeks in which the rank-1 occupant changes | 52% | 39% | 3% | 6% |
| Weeks in which the rank-10 occupant changes | 94% | 98% | 88% | 74% |

- On Reddit the rank-1 seat is a near-monopoly: r/AskReddit held it for 209 of 213 weeks, and r/memes for 196 of 212 (14 changes). Rank 10 changes hands most weeks everywhere.
- r/AskReddit's 2019 share (11.3% of the top 12,500's comment activity) was about six times r/politics' (1.9%). A lead that size explains the stable top seat on Reddit and the revolving door on Facebook.

**Figure 2: "Big is not safe".**
- *Panel A:* x = log activity of the permanent-rank stratum (K/64 to K); y = log SD of one-year lasting change. Data points with bootstrap bars for comments, submissions and Facebook, and two reference slopes: firms (−0.2) and independent items (−0.5). Punchline: the data lines are almost flat.
- *Panel B:* x = rank cut-off on a log scale (10, K/64, K/16, K/4, K/2); y = turnover per block, one line per platform, labelled with block length. Inset: share of weeks the rank-1 seat changes, by platform. Punchline: the top is the most contested region, except at Reddit's very first seat.

**Referee audit**

- *"Your raw exponent cannot be compared with firms."* Accepted: the raw estimator is uninformative (§2z-dj). Cite only the lasting β and its recovery checks (§2z-dq).
- *"Size-blindness is what exposes the top."* This was withdrawn as a discovery (§2z-dj). The top turns over fastest because the head is flattest, a matter of geometry shown in 20-seed calibrated worlds. Present 2a/2b and 2c as two separate facts.
- *"Heavy-tailed engagement per item could fake γ ≈ 0.04."* That would need a tail index α ≈ 1.04, which is argued implausible but not measured; per-item scores from the raw archives would settle it (§2z-dc).
- *Limits.*
  - Survivorship: 2–7% of the lower strata drop out of the presence filter, which biases β down. The range covers two to three decades of size, and the units are karma and interactions, not views (§2z-dc).
  - Instagram's turnover is not monotone in rank.
  - Why the head is flatter than homogeneous growth predicts (37–41% on comments after the entry/exit correction; §2z-dl R11) is open.

---

### Insight 3 — Gains fade, losses last (on community platforms)

**Claim.** On Reddit, a community that has just lost a lot of attention tends to keep losing it, while one that has just gained a lot tends not to keep gaining. The asymmetry is large, survives co-movement clustering, and runs opposite to what random growth produces. On the two broadcast platforms it is absent or reversed.

**Why it matters.** This is the program's strongest claim that is not mechanical: the round-8 referees agreed it is the best result (§2z-dr). It says the one-sided risk on community platforms is erosion that compounds, not runaway success. For a community or creator, a sudden boom is mostly temporary; a slump is a warning.

**How D is measured** (`round3_gold_benchmark.py`). On Reddit, take a community's year-apart change in quarterly-average log activity, skip 13 weeks, then take the next such change, demeaned within permanent-rank tiers. *p_fall* is the share of the bottom tenth's fall that repeats; *p_rise* is the same for the top tenth's gain; D = p_fall − p_rise.

**Evidence nuggets**

*3a. Per-platform anatomy* (R6 gold `emp`, entity-cluster 90% intervals):

| | Facebook | Instagram | Comments | Submissions |
|---|---:|---:|---:|---:|
| Window | half-year changes, 4-week gap | 16-week changes, 4-week gap | year-apart, 13-week gap | year-apart, 13-week gap |
| Gapped persistence ρ | −0.095 [−0.112, −0.080] | −0.021 [−0.034, −0.010] | +0.145 [+0.135, +0.156] | +0.155 [+0.138, +0.171] |
| p_fall | −0.111 | −0.081 | **+0.158** | **+0.240** |
| p_rise | −0.142 | +0.006 | +0.026 | +0.018 |
| D | +0.031 [−0.013, +0.079] | −0.087 [−0.122, −0.050] | **+0.132 [+0.109, +0.155]** | **+0.222 [+0.182, +0.266]** |

- Banded against homogeneous growth: D = +0.22 [0.18, 0.25] on submissions and +0.13 [0.12, 0.15] on comments, against −0.07 and −0.05 in null worlds. Relative to that null, declines persist about three times as strongly as gains (§2z-ds).
- A 50-cluster co-movement bootstrap widens the intervals (comments [+0.077, +0.188]; submissions [+0.146, +0.283]) but D stays positive at all six origins. Facebook's interval crosses zero (§2z-dx P1.3).

*3b. Slide-ready sentences from the decile curves* (R6 gold `dec_x`/`dec_y`):
- **Submissions:** the bottom tenth fell 1.12 log units (lost about two thirds of its activity), then lost another 0.27 the next year. The top tenth rose 1.60 (about fivefold), then added only +0.03.
- **Comments:** the bottom tenth fell 1.38 and then lost another 0.22; the top tenth rose 1.86 and then added +0.05. The ninth tenth (+0.72) went on to add +0.11. Moderate gains last; the largest gains are mostly boosts.
- **Facebook:** the bottom tenth fell 1.49 in a half-year and then recovered +0.16; the top tenth rose 1.77 and gave back 0.25. Everything reverts.

*3c. Who carries it.*
- Participation carries it. Persistence in item counts is +0.14 to +0.19, against +0.02 to +0.07 in activity per item. It is decline: within fallers +0.19 to +0.20, within risers −0.02 to +0.02 (§2z-dg A4).
- On item counts D is +0.10 on both ladders (§2z-ds).
- Persistent decliners carry 40–60% of the slide's excess over random growth, though they are about a fifth of members (§2z-dk).
- Consecutive 26-week declines run longer than gains (r2 = 1.29 on comments, 1.25 on submissions, against nulls of about 0.97–1.04). On Facebook r2 is 1.02, inside its null (§2z-dx P1.2).

*3d. A parsimonious mechanism reproduces it without being fitted to it.*
- Combine symmetric persistent trends (about a one-year half-life, from gapped covariance that decays to zero by 39 weeks; §2z-dy D3) with one-sided fading boosts. Big losses are then mostly trends, and big gains are mostly boosts.
- Third moments separate the planted worlds, and Reddit shows the combined signature (§2z-dx P1.1).
- Common-S3 (14–15 scalars, never fitted to D) gives D = +0.149 on comments (data +0.132) and +0.163 on submissions (data +0.222). The symmetric S2 gets the wrong sign, −0.04 (§2z-dy).
- Out of period, fitting 2019–20 and simulating 2021–22, submissions D is +0.163 [+0.144, +0.190] against +0.133 in the data, and ρ is +0.085 against +0.102 (§2z-dy).
- Boosts calibrated only to the skew of single changes account for the gains half of the asymmetry, but not the persistence of large declines (R20; §2z-dv).

*3e. Not a "decline state".* A sign-preserving within-entity time-permutation null explains 100% of Reddit's excess decline runs (§2z-dy D2). The runs reflect each community's own persistent direction, not a switch into a temporary decline regime.

**Figure 3: "Gains fade, losses last".**
- *Panels A–D:* x = mean first-window change by decile (log units); y = mean subsequent change. Data dots with 5–95% bands from homogeneous worlds. On Reddit the curve rises (momentum) with a downturn at the top decile; on Facebook it slopes downward (reversion). Annotate p_fall and p_rise.
- *Panel E:* dot-and-whisker D by platform, with cluster intervals and the null-world values (−0.07, −0.05) as hollow markers. Punchline: a large positive asymmetry on community platforms, absent on feeds.

**Referee audit**

- *"Regression to the mean or averaging artefacts."* Changes are gapped, stratum-demeaned and grouped by permanent rank. Against an averaging null, momentum is still +0.14 with disjoint supports and a half-year gap, against −0.005 in a world without persistence (§2z-df).
- *"The 2020 surge or the July 2021 capture change."* Persistence survives each when taken one at a time (§2z-di). None of the comparisons excludes both; the bridge protocol draft carries that test (P5; draft, NOT adopted).
- *"Lifecycle or age."* Fixed growth differences reproduce persistence (§2z-dq) but not the asymmetry; no calibrated heterogeneous form gives D > 0 (§2z-ds). Community age as a rival to size was raised (§2z-ck) but not measured, and getting the metadata is owner-gated (§2z-dw).
- *Limits.*
  - The mechanism is incomplete: decline runs and leverage remain short in the model (S3 r2 1.06–1.09 against 1.24–1.28; §2z-dx). Round 6's S3 lasting law is poorly identified on Reddit, with most bands clamping to zero (D11; OPUS_R8 §1.6), so read 3d as "a simple mechanism suffices to produce it", not "the mechanism is identified".
  - Facebook has 86 weeks and its D includes 0. Instagram's D is negative and unexplained.

---

### Insight 4 — Two engines of attention: hits on feeds, turnout in communities

**Claim.** What moves an entity's attention depends on the platform's architecture.
- On the broadcast/creator feeds (Facebook pages, Instagram accounts), lasting change comes mostly from **engagement per post**. Weekly fortunes are noisy, and changes revert.
- On Reddit communities, lasting change comes mostly from **the number of posts and comments**, that is participation. Weekly noise is low, and changes persist with about a year of memory.

**Why it matters.** It turns "platforms differ" into a measurable split with a mechanism. Every post on a feed is a new draw from the distribution machinery. A community's attention is made by people showing up, and turnout has momentum. This is the bridge from a common grammar to platform-specific consequences, and the natural framework for YouTube (uploads × views per video).

**Evidence nuggets**

*4a. Variance split* (`stage1_asymmetry_results.json`, `two_channel`; weekly lasting variance, with my computed share of the total; REPORT §2 quotes 65–77% and 63–74%). Item supply N = log(1 + items); engagement per item E = X − N.

| | Facebook | Instagram | Comments | Submissions |
|---|---:|---:|---:|---:|
| Total | 0.0176 | 0.0252 | 0.0130 | 0.0098 |
| Items N | 0.0048 (27%) | 0.0055 (22%) | **0.0100 (77%)** | **0.0063 (64%)** |
| Engagement per item E | **0.0130 (74%)** | **0.0158 (63%)** | 0.0007 (5%) | 0.0026 (27%) |
| Gapped ρ, N / E | −0.044 / −0.087 | −0.063 / +0.006 | +0.133 / +0.076 | **+0.171** / +0.027 |

- The items' share of one-year change variance (§2z-dc P) is 0.86 on comments, 1.05 on submissions (items and engagement move against each other) and 0.24 on Facebook.
- Facebook's whole fading-boost third-moment signature sits in E (μ21 −0.139, μ12 +0.167; §2z-dx P1.4).

*4b. Persistent trends.* The net drift moment is negative on Facebook (z ≈ −5, OPUS_R8). Reddit cut to Facebook's length recovers σ_d of 0.0085–0.0107 a week (§2z-dy D3). Instagram's σ_d is **unidentified** at 52 weeks (§2z-dy).

*4c. Like for like* (R19, §2z-dv: Reddit cut to Facebook's 86 weeks and dates, each against its own homogeneous control):

| Excess persistence at gap 0 / 4 / 8 weeks | |
|---|---|
| Submissions | +0.078 / +0.101 / +0.121 |
| Comments | +0.061 / +0.104 / +0.150 |
| Facebook | +0.009 / +0.034 / +0.060 |

D_FB is +0.18 [0.12, 0.23] and +0.11 [0.07, 0.14] on the two Reddit ladders, against Facebook's +0.05 [−0.01, +0.10].

*4d. Texture.* Weekly noise at rank K is 0.84 on Instagram, 0.49 on Facebook and 0.29–0.30 on Reddit. Weekly absence near K is 7.7% on Instagram, 1.4% on comments, 1.0% on Facebook and 0.18% on submissions (REPORT §3).

**Figure 4: "Hits versus turnout".**
- *Panel A:* horizontal stacked bars, one per platform: share of lasting variance from item supply against engagement per item, with persistence printed for each channel. Punchline: the two classes are mirror images.
- *Panel B:* x = gap in weeks (0, 4, 8); y = excess persistence over the platform's own matched control. Two rising Reddit lines and a flat Facebook line. Punchline: same dates and lengths, different memory.

**Referee audit**

- *"Two platforms per class, confounded."* Yes: confounded with metric (interactions against karma), population, ranking system and era. R19 removes length and date only. Present this as a strong, pre-registrable hypothesis, not a law.
- *"It was found after the fact."* Correct. P1.4 predicted that item supply would dominate everywhere and scored PARTIAL (§2z-dx), so the split is a surprise produced on development data.
- *"Instagram's item channel is an artefact of the query."* Partly. On Instagram the item count is a count of matching posts, it carries 23–41% of displacement variance in the body, and its reading as a bound was withdrawn (§2z-cx, §2z-da). Lean on Facebook for the feed side.

---

### Insight 5 — Concentration follows the leaders' drift, and can fall fast without any challenger winning

**Claim.** The share held by a platform's head is set by a balance between steady replenishment from below and the incumbents' slide. On Reddit in 2019–22 the head lost about a third of its share in three years. Displacement stayed steady and the incumbents' own decline did the work. Measured movement accounts for the change after the fact, but stationary models did not foresee it and its cause is not identified.

**Why it matters.** Concentration on platforms is often read as a stable attribute or as the fruit of a few challengers' success. Here it is a flow quantity that can move within a year or two, mainly through the decline of incumbents who keep their rank.

**Evidence nuggets**

*5a. Arithmetic head shares by year* (`out_head_named.txt`; shares of the year's top-K total):

| | 2019 | 2020 | 2021 | 2022 |
|---|---:|---:|---:|---:|
| Submissions, top 78 | 50.2% | 49.8% | 41.8% | 34.0% |
| Comments, top 195 | 61.0% | 56.6% | 52.6% | 49.7% |

For comparison, Facebook's head share by half-year block is 0.239, 0.222 and 0.229, and Instagram's by quarter is 0.437 to 0.420 (R6 gold).

*5b. Named cases* (owner-permitted file):
- **The 2019 incumbents:** their combined share fell from 50.2% to 25.0% (submissions) and from 61.0% to 40.2% (comments). The share fell for 74% and 77% of them. The ten largest losers carry 66% and 44% of the loss.
- **Kept the seat, lost the share:**
  - r/memes: 7.0% → 1.8% while it held rank 1 most weeks.
  - r/AskReddit: 11.3% → 4.9% while at rank 1 in 209 of 213 weeks.
  - r/dankmemes: 5.6% → 0.8%.
  - r/PewdiepieSubmissions: 2.7% → about 0.
- **Gained within the 2019 head:** r/AmItheAsshole 1.7% → 3.3% (comments); r/MadeMeSmile 0.3% → 1.2% (submissions).
- **Newcomers:** 31 of the 2022 top 78 (submissions) and 81 of the top 195 (comments) were not in the 2019 head. Examples: r/antiwork (rank 1,326 in 2019) and r/Eldenring (3,020); r/ukraine was rank 6,631 on comments.

*5c. Steady replenishment, swinging leaders.*
- Reordering adds a steady +0.08 to +0.11 log units a half-year on comments, at every rank (§2z-cr). Displacement adds +0.04 to +0.08 of the share a year at every cut-off.
- The members' own term for the submissions head was −0.24 and −0.26 a year in 2020–22 (§2z-dg A8).
- The comments head's one gain (about March–September 2021) was broad: 59% of the top 781 gained (§2z-cr).

*5d. Accounted for, not forecast.*
- With same-year slides the rate law accounts for the ladder's change in 60 cells (slope 0.88, correlation 0.90; §2z-cg). From the previous year it forecasts submissions and fails on comments (§2z-cg).
- Out of period (R6 gold, fit 2019–20):
  - comments' 2022 head share is 0.506, against S2 0.585 [0.555, 0.618] and S3 0.619 [0.549, 0.824];
  - submissions' is 0.356, against S2 0.566 [0.490, 0.642] and S3 0.497 [0.441, 0.652].
  - Both observations fall outside both models' 5–95% bands.
- Individual share shifts, by contrast, are forecastable: correlations of 0.57–0.81 at the head (§2z-dy).

*5e. Ruled out or not shown as causes.*
- The platform's growth does not account for drift by rank (correlation 0.02 on comments, −0.28 on submissions; §2z-ch).
- The head's fall does not sit at the archive's file boundaries, and banned or collapsed communities do not matter (§2z-dq).
- Against placebo years, the June 2021 Home-feed change does not distinguish the submissions head's fall (X1 FAIL), although the next tier and the comments head rose that summer as in no placebo year (§2z-da).

**Figure 5: "How the head lost a third of its share".**
- *Panel A:* stacked area over 2019–2022 for the submissions top 78: the 2019 incumbents' combined share (50.2 → 25.0) under the newcomers' share, with the total head share as a line. Sparklines for r/memes and r/AskReddit (rank held against share).
- *Panel B:* the model's 2021–22 head share as a 5–95% bar against the observed point, for both ladders. Punchline: the leaders lost share without losing their seats, and no stationary model expected it.

**Referee audit**

- *"The 2019 head is selected on 2019 luck."* Annual blocks average out swings with half-lives of 4–10 weeks, and the model bands in 5d build in the same selection. The observed shares still fall outside them.
- *"Leaders lose ground is mechanical."* An arithmetic within/displacement split is biased even in neutral worlds; the headline "leaders lose ground" was killed by that check (§2z-dc). Rely on the cohort descriptives and the cohort-based rate law, not on the arithmetic within term.
- *"Platform design did it."* Not shown (X1 FAIL). The owner's framing lets the paper stay agnostic about what sets drift by rank (§2z-cj).
- *Limits.* One platform and one episode, during COVID and a feed redesign. Activity is measured in karma, not views. The fall of the Reddit head is a case study, not a law.

---

## 4. The paper's spine

1. **The puzzle:** a durable shape with fast-changing members (Fig. 1A).
2. **The answer:** a flow equilibrium, set by volatility against slide and tested by crossings at every rank on three platforms (Insight 1).
3. **Who is safe?** Almost nobody; the top is the most contested place (Insight 2).
4. **The departure from random growth:** on communities, gains fade and losses last (Insight 3).
5. **Why platforms differ:** hits against turnout (Insight 4).
6. **The consequence:** concentration is a moving balance that can fall fast, and what sets the leaders' drift is the open frontier (Insight 5).

The model: one 11–12-scalar grammar for all four ladders (Common-S2), with the asymmetry channel as a 14–15-scalar comparator (Common-S3).

The owner's adopted title is "Turnover within digital platforms closely matches random growth models" (§2z-dv). §2z-dw flagged once that this title advertises the near-identity part. A frame led by Insights 3 and 4 would put the non-mechanical results first; that choice is the owner's.

---

## 5. Claim boundary: established on development data vs awaiting held-out confirmation

| Claim | Development status | Main caveat | Held-out test (candidates, not adopted) |
|---|---|---|---|
| Crossing balance at every rank | holds on comments, Facebook, Instagram; submissions short | near-identity | boundary ratio in [0.80, 1.25]; immediate crossings > 90% (REPORT §6 T3) |
| Exits are crossings | 95.7–99.2% (Instagram 76% + 22% returns) | Instagram absences | same (T3) |
| Weak size dependence | β 0.02–0.13 | survivorship, units | size–variance exponent (bridge draft P6) |
| Top most contested | monotone on 3 of 4 | Instagram exception; Reddit rank 1 | turnover by cut-off |
| Gains fade, losses last | D +0.13 / +0.22 on Reddit; not on feeds | mechanism incomplete | D > 0 on Reddit 2023–24, incl. on item counts (P5, P8, draft); Wikipedia: D ≤ 0 |
| Hits against turnout | split on 2 + 2 platforms | confounds; found after the fact | YouTube uploads × views per video (T2) |
| Concentration follows drift | Reddit 2019–22 | one episode | rate-law accounting; draft 2023 forecasts (§2z-cf) |
| Common grammar | 11–12 scalars on four ladders | submissions gate | φ in [0.75, 0.96], s_vol in [0.55, 0.90] (T1); T4–T5 |

No held-out protocol is adopted. A dataset can confirm only once, and opening the bridge, Wikipedia or YouTube needs the owner's word naming it.

---

## 6. Claims I would not make

- "Flattening" as a discovery: c/s̄ = S\*/S is a state, not a mechanism (§2z-dj).
- "Size-blindness exposes the top" (§2z-dj).
- The raw size exponent compared with firms (§2z-dj).
- "Platform design steered concentration": X1 FAIL (§2z-da).
- A "decline state" (§2z-dy D2).
- A universal 26-week boost half-life: the estimate sat at the grid ceiling (§2z-dy).
- Instagram σ_d = 0 as an empirical result: it is unidentified (§2z-dy).
- A large separation of time scales (§2z-dq, §2z-ds).
- Better forecasts of structure than simple baselines; claim explanation and counterfactual instead (§2z-co).
- "Leaders lose ground" from the arithmetic within term (§2z-dc).
- Fixed growth differences as the explanation of the asymmetry (§2z-ds).
- "The 12-scalar model beats every baseline": it loses the submissions gate (§2z-ea).

---

## 7. Sources I read

- `llm_fitting/MODEL_STATUS.md`: §2z-dx … §2z-eb, plus §2z-cd, cg, ch, cm, co, cr, cs, ct, cv, cw, cx, cy, da, dc, dg, dj, dk, dl, dm, dn, dp, dq, ds, dv.
- `llm_fitting/PROGRAM_STATE.md`, lines 1–530.
- `runs/2026-11-25_common_model/`:
  - `REPORT.md`;
  - `fable_v2/FABLE_REPORT.md`;
  - `opus_r8/OPUS_R8_REPORT.md`;
  - `astra_v2/ASTRA_REPORT.md` (§1–2);
  - `stage1_asymmetry_results.json`;
  - `round6_meta/final_bench/candidate_gold_benchmark_results.json`;
  - `round3_gold_benchmark.py` (metric definitions).
- `runs/2026-10-18_pnas_push/out_head_named.txt` and `head_named.py`.

I did not open the forbidden synthesis files or `substantive_council/`, and made no contact with sealed or exposure-unknown data.
