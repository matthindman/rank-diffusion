# Takeover assessment and plan to publication — PROPOSED, NOT ADOPTED

_Claude Fable 5 (Anthropic, `claude-fable-5-2`), 2026-11-10, from commit 7ebb761. Written at the owner's request for a from-scratch assessment of the draft paper and the core models and a plan to publication. Record entry: MODEL_STATUS §2z-dw (PLANNING ONLY). Nothing here changes a default, a frozen stack, a protocol, the claim set or the manuscript. Every gated step is marked **[owner]**._

## 0. What this assessment rests on

Read in full: `PROGRAM_STATE.md`; the manuscript `paper/pnas_draft.tex` (v9.5) with its three figures and Table 1; the SI's model, Facebook, provenance, uses and registration sections; `rankdiff_rdm.py` (estimation and the simulator's state); `null_worlds.py`; the last Opus referee report of round 9; the exposure ledger; the outline of the bridge protocol draft v3.2.

Not done, and the reader should weigh the assessment accordingly:
- **No analysis was rerun.** `/Volumes/T9` and the WD drive are not mounted, so no panel could be loaded. Every number below is quoted from the manuscript or the record, not recomputed.
- **No number in the manuscript was re-checked against its saved output** by me. The round-9 referee did that for Table 1's Facebook block only.
- `minimal_rankdiff.py` and `rankdiff_kalman.py` were not re-read line by line; I read how the paper's model calls them.
- MODEL_STATUS was read through the digest and its last three sections, not end to end.

## 1. The verdict in one paragraph

The measurement work is careful and mostly sound, and the manuscript is honest to a fault. But the paper as it stands is not ready for PNAS and more revision of the text will not make it ready. Its headline result is, by its own account, close to an identity. Its one real discovery (large declines persist, large gains do not) is unexplained, comes from one four-year window that includes 2020, and has never been tested on data the program had not already examined. Its "general platforms" claim rests on two platforms, one of them 86 weeks long and impossible for anyone else to replicate. The model behind the simulated worlds is larger than the paper says, carries three known artifacts, and reproduces neither the discovery nor the hierarchy's falls. Nine rounds of simulated refereeing in four days moved the score from 6 to about 7 and then stopped; the referees themselves say the ceiling is evidence, not presentation. The route to publication is therefore: harden what exists, simplify the model, then spend the confirmation on new data under one frozen protocol, and only then rewrite the paper around whatever is confirmed.

## 2. Assessment of the paper

### 2.1 What I would stake the paper on

1. **The measurement method.** Cohorts fixed by permanent rank on disjoint blocks, lasting variance from how variance grows with spacing, and every statistic computed by one code path in the data and in simulated worlds. This is better practice than most of the literature it cites.
2. **The fact pattern.** Membership turns over fast and the shape slowly, on both platforms; r/memes holds rank one in 196 of 212 weeks while its share falls from 7.0% to 1.8% (manuscript, Results 1).
3. **Size gives little protection.** The size exponent of lasting volatility is 0.02 on Facebook and 0.04–0.13 on Reddit against 0.15–0.2 for firms (Results 2; §2z-dq for the recovery). This is cross-platform, not mechanical, and contradicts a common reading of "entrenchment". It is the strongest general result in the paper and it is the last clause of the first finding.
4. **The asymmetry on Reddit.** D = +0.22 [0.18, 0.25] and +0.13 [0.12, 0.15] against −0.07 and −0.05 in homogeneous worlds (§2z-ds). Robust inside the development window, banded, positive in every split.
5. **The accounting.** The rate law and Gomez's decomposition are correct and useful as bookkeeping.

### 2.2 What will sink it at a strong journal

1. **The headline is a near-identity.** The crossing relation returns 1.04–1.12 in any simulated diffusion of levels; the turnover reconstruction uses each interval's observed moves. The manuscript says both ("an instrument, not a test of mechanism"; "checks turnover's kinematics, not random growth"). A title and an abstract that lead with them invite the response "so what was tested?".
2. **Nothing is confirmatory.** Every result is from development data examined many times. The SI's registration table lists well over a hundred expectations, a large share failed or post hoc. Registering expectations before each run on data already seen is good hygiene; it is not out-of-sample evidence, and a referee will say so.
3. **The time dimension is about two.** Year-apart changes over 2019–2022 give two or three non-overlapping pairs, one spanning the 2020 surge. Bootstrapping communities treats 5,000–12,500 units as independent draws when they share shocks by topic, by ban wave and by platform change. The intervals on persistence and D are therefore too narrow by an unknown factor. "Declines persist" may describe one episode on one platform.
4. **Breadth.** The owner's frame is attention on digital platforms, Facebook central (§2z-dt). The evidence is two platforms. Facebook contributes vivid facts and kinematics; its persistence excess holds at one gap and its D has an interval that includes zero (§2z-du). CrowdTangle closed in 2024, so the central dataset cannot be extended or replicated by anyone.
5. **The model's role is confused.** It is presented both as the benchmark (a null) and as a contribution. As a null it should be minimal; it is not (section 3). As a contribution it fails at the two things a reader would want from it: the asymmetry and the falls of the heads.
6. **The discovery has no mechanism.** Fixed differences give the wrong sign, a decline state gives the sign with too little persistence, boosts explain the gains half only, and the forms do not combine (§2z-dq, §2z-ds, §2z-dv). The Discussion's sentence "gains arrive as boosts that fade, while losses last" is a description offered as a hypothesis.
7. **Readability.** The abstract carries twelve numbers. The asymmetry paragraph is 300 words. Table 1 codes results as "in / above / below / edge", which has to be decoded cell by cell. The text reads as a defence against referees and not as an argument for a reader. The owner plans a human rewrite; it needs a settled argument to rewrite.
8. **Data availability.** Facebook exports cannot be shared, Reddit panels are not deposited, and "regenerated on request, not transferred" is weak against PNAS's policy. At least one ladder should be fully open.

### 2.3 Smaller defects found on this read (all fixable in text or saved outputs)

- The file header says "DRAFT v8"; the content is v9.5.
- The abstract's "0.80–1.07 on Reddit" mixes two frames: 0.80 is the full-panel estimator on submissions and 1.04 the universe frame that the worlds use.
- Fig. 2B's annotation "pooled ratio 0.94" does not appear in the text beside the per-ladder ratios.
- Fig. 1D's labels overlap; figure file names (`fig4_v5` is Fig. 3) do not match figure numbers.
- The Significance statement's hook, "the page with the most interactions changes in half of all weeks", is passing noise between near-tied pages. It sits badly beside the paper's own insistence on separating lasting from passing movement.
- `references.bib` has 87 entries written by agents. Fourteen were checked against sources (SI, Use of AI). All 87 need checking, including the 2025–2026 items (`bakersmyth2026`, `mallmin2026`, `teblunthuis2025`, `cima2024`).
- Author, affiliation, acknowledgement, repository DOI and Page-ID items are placeholders.

### 2.4 The review process itself

Rounds 1–9 found real errors every time, which is the case for having run them. But the last three rounds returned 6.5–7.5 with the same message: sealed confirmation, a mechanism on the central platform. Another round on an unchanged evidence base would be the "reviewing an unchanged result again" that the skill warns against. I propose no further referee rounds until the confirmation has run.

## 3. Assessment of the models

### 3.1 What the paper's model actually is

The main text shows one equation: a lasting level with rank drift and a two-parameter size law, "plus a passing swing, a fast swing and noise". The implementation (`rankdiff_rdm.py`, `lasting="movinghome_vp"`) is model A's full estimator with a moving home on top:

- from model A: step profiles over about 55 knots for the fast swing's variance and persistence, the reverting component's variance and rate, observation noise and exit rates; a lognormal entity amplitude; Student-t innovations; empirical rebirth levels;
- from the moving home: a pooled swing rate, band variances, σ₀ and β, and a drift by rank on about 80 points solved numerically so that the training ladder holds.

So the benchmark called "random growth" has several hundred estimated values, and the drift is fitted to the stability the paper then reports. PROGRAM_STATE's residual 7 ("parsimony is unmeasured") is still open, and it now matters for the paper: a reader in economics or physics will ask how many parameters the null has.

### 3.2 Three artifacts in the simulator

1. **Extreme simulated weeks.** `st * self.sqv * _tdraw(...)` (`rankdiff_rdm.py:580`) multiplies a t innovation by a lognormal amplitude inside an AR(1) whose persistence is interpolated up to 0.99. One to four of 20 runs then contain a week far above anything observed (27 log units against a leader at 17, §2z-du). The paper now reports medians for every statistic in levels. That is a workaround for a defect in the null, and the bands on those statistics remain contaminated.
2. **The starting ladder.** Worlds started from sorted filtered levels begin 6–7% steeper than the data, and Facebook's head turnover came right only after the ladder was compressed by one scalar, c = 0.96 (§2z-dv, R18-D). The cause is general: the ladder of latent levels is not the sorted ladder of filtered levels, because sorting noisy estimates spreads them. A scalar fitted to four ranks is a patch.
3. **The head's drift is extrapolated.** `drift_hold_numeric` does not steer the drift above rank 20 (`k_min`), holding it at its rank-20 value. The paper's most quoted statistics are about the top 10 and the top 54–78.

Also present: silent floors and clips (`sp` floored at 10% of its variance, `ladder_slope` clipped at 0.15, `BETA_CLIP`); two columns of Table 1 ("calibrated model", "matched control") that are the same model with the drift found two ways; a drift fixed point run on three seeds.

### 3.3 Code and process risk

The analysis code behind the paper was written between 18 and 22 October by one agent line, across a chain `minimal_rankdiff → rankdiff_kalman → rankdiff_rdm → r12 → r16 → r17 → r18 → r20`, each layer adding opt-in fields. In those four days the record lists a missing drift term, entry and exit counted twice, a variance error, a mislabelled share (twice), a mean contaminated by degenerate runs, and an estimator reading a different frame from the worlds. Each was caught, which is to the process's credit. But the headline estimators have one implementation each, and numbers reach the TeX by hand with a comment naming the output file. Before a one-shot confirmation is spent, the estimators should be re-implemented blind and the numbers bound to outputs mechanically.

### 3.4 The gate and model A

The rolling-origin movement gate cannot distinguish the lasting processes that matter to this paper: all corrected arms are within 0.03 of each other (§2z-dg). It remains the adoption rule for the movement stacks and I propose no change to it. For the paper it is supporting material at most. Model A's frozen stacks stay frozen and stay out of the paper's argument except as the source of the passing parts, until the reference model below replaces them there.

## 4. Strategy

The paper needs three things it does not have: an out-of-sample result, more than two platforms, and a null model a reader can hold in their head. All three are obtainable, in this order:

1. **Harden** the existing results with no new data (Phase 0–1).
2. **Simplify** the model to a small reference model and remove its artifacts (Phase 1).
3. **Characterize** the asymmetry by declared moments, so the confirmation can tell "losses last" from "boosts fade" (Phase 2).
4. **Confirm once**, on several new datasets under one protocol frozen beforehand (Phase 3).
5. **Rewrite** around what was confirmed, and submit (Phase 4).

The owner's standing instruction is that sealed data stay closed "until we've squeezed every last ounce of juice from what we have" (§2z-dv). My reading is that Phases 0–2 are the remaining juice, and that after them the binding constraint is evidence. Whether and when to open anything is the owner's decision.

## 5. The plan

Each item says what it produces and what would count as done. "Open" items need no permission under AGENTS.md; **[owner]** items do.

### Phase 0 — takeover hygiene (no data drive needed)

- **0.1 Number manifest.** Every number in the main text and Table 1 becomes a TeX macro generated from a saved output by one script, with a check that fails the build on a mismatch. Done when the manuscript compiles from macros and a deliberate edit to an output file breaks the build. This is the manifest proposed in §2z-ak and never built.
- **0.2 Reference audit.** Each of the 87 bibliography entries checked against its source (existence, authors, year, venue, and that the cited claim is in it). Done when a table of 87 rows with a verdict each is in the repository.
- **0.3 Simulator audit.** A written list of every clip, floor, extrapolation and seed count in `rankdiff_rdm.py` and the world builders, with how often each binds in the Table 1 worlds (the binding rates need T9; the list does not).
- **0.4 Text defects of section 2.3** fixed where they are not claim language. Abstract and Significance changes are claim language: **[owner]**.
- **0.5 Blind re-implementation brief.** A brief for Codex (a `QUEUE.md` row) giving only the Methods text and SI definitions of six estimators: crossing ratio, turnover reconstruction, size exponent, gapped persistence, D, Gomez's split. No recorded numbers. Done when the brief is committed; the run is 1.1.

### Phase 1 — harden and simplify (development data; needs T9)

- **1.1 Blind re-implementation run.** Codex computes the six statistics on the three panels from the brief. Agreement within each statistic's Monte Carlo or bootstrap error is the criterion; any disagreement is resolved before anything else is read. This also tests whether the Methods are sufficient to reproduce the paper.
- **1.2 Honest uncertainty in time.** For persistence and D: (a) each origin reported as a replicate, not only the average; (b) a bootstrap over co-movement clusters of communities in place of single communities; (c) leave-one-year-out. Expectation to register first: the sign survives everywhere and the intervals widen by a factor between 1.5 and 3. If the cluster interval on D includes zero on either ladder, the manuscript's claim is weakened before any referee does it.
- **1.3 The reference model.** A new opt-in module of about 300 lines with no dependence on model A's banded profiles:
  - lasting level: random walk, size law (σ₀, β), drift by rank from the Atlas balance at the measured ladder in closed form, so the drift adds no free values;
  - one passing AR(1) swing and observation noise, each a two-parameter function of size, the noise pinned by the daily replication floor as in Spec-B;
  - innovations drawn from the panel's own standardized residuals (bounded by what was observed);
  - entry and exit as a two-parameter function of rank.

  About ten scalars. Test, with expectations registered first: does it reproduce the homogeneous columns of Table 1 on all three panels within their bands? If yes, it becomes the paper's benchmark and "random growth with ten parameters reproduces turnover" is itself a result (skill rule 10). If not, the failing rows say which banded profile carries real information. Either outcome closes residual 7 for the paper. Adopting it as the paper's model is **[owner]**; building and testing it is open.
- **1.4 Bounded innovations in the existing simulator** (opt-in flag, defaults bit-identical). Replaces t innovations by draws from the empirical standardized residuals. "Thinner tails" is on the refuted list (§2z-x, §2z-y); this is not that proposal. The new evidence that reopens the question is §2z-du: simulated weeks ten log units above any observed. Done when every statistic in levels can be reported as a mean with an uncontaminated band, and the tail statistics of §2z-y are no worse.
- **1.5 A deconvolved starting ladder.** Choose starting levels so that the simulated first-block ladder, passing parts included, equals the data's at every rank (a fixed point on order statistics). Replaces the scalar c. Registered question: does the Facebook ordering failure (top 219 turning over faster than top 54, R18-D2) survive it?
- **1.6 Recovery and power** of each primary statistic in the reference model: planted β, planted persistence, planted D of each kind. Extends `runs/2026-10-18_bridge_power/`.

### Phase 2 — what the asymmetry is (development data)

- **2.1 Third-moment split.** With x the first year-apart change and y the next (stratum-demeaned, gapped as now), the cross moments E[x²y] and E[xy²] separate two readings that D mixes. Skew in lasting growth differences enters both equally; a boost that arrives in x and fades in y enters them with opposite signs. The algebra, the confound from volatility that correlates with growth, and recovery in planted worlds come first; the data are read only after the planted worlds separate the two readings. This gives the confirmation two numbers with fixed interpretations instead of one number with two.
- **2.2 Runs of decline.** The distribution of the number of consecutive half-years a community declines, against a sign-symmetric null and against each world. A persistent decline state predicts long runs; fading boosts do not.
- **2.3 A decline-onset form calibrated to 2.1 and 2.2,** not to D or to persistence. One candidate, chosen before the run: an onset hazard and a decline rate, the state ending at exit. D and persistence are then tests. If it fails, the paper reports the regularity without a mechanism, which is acceptable if 3 confirms it.
- **2.4 Community age.** The panels hold no creation dates (§2z-ck). Reddit's public subreddit metadata would supply them, with ban, quarantine and private status. Question: does age, or status, absorb D? Acquisition is **[owner]**; it is metadata about communities, not users.

### Phase 3 — confirmation (all gated)

One protocol, frozen and committed before any contact, mirrored to an outside registry (OSF or AsPredicted) for a timestamp an editor will recognize. Primaries, each with estimator, prediction, band and reading fixed from development data:

| primary | prediction from development data | what a failure means |
|---|---|---|
| size exponent of lasting volatility | below 0.15 on every ladder | size does protect on that platform |
| crossing ratio | within the registered margin of 1 | the instrument does not transfer; the other primaries on that ladder are void |
| turnover against slope | faster where the ladder is flatter | geometry does not order turnover there |
| gapped persistence | above the ladder's own homogeneous worlds | random growth suffices there |
| asymmetry D, with the two cross moments | positive; signs of the cross moments as fixed in 2.1 | losses do not outlast gains there |

Datasets, in my order of value. Each is an **[owner]** decision, and each acquisition is separate from each unsealing.

1. **Wikipedia pageviews, 2015 onward.** A census, public, redistributable, ten years, no query censoring. It is the only candidate that fixes the time dimension, the breadth and the data-availability problem together. The 2025-01 month is EXPOSURE UNKNOWN and needs its audit, or is excluded. Protocol choices already listed as open in PROGRAM_STATE (entity key, universe rule, cap) get settled here.
2. **Reddit before December 2018.** Not in the ledger, so NOT ACQUIRED. Same source as the development panels, no API change, no 2020, no 2023 blackout, and several more years. I rate it above the bridge for the persistence and asymmetry primaries. Score capture in the early archive differs, so item counts would be primary. The owner may know reasons the panel starts in 2018 that rule this out.
3. **The Reddit bridge, 2023-01 to 2024-06.** In hand except one archive, on a failing drive. The source changes at 2023-04 and score retrieval at 2023-11, and June 2023 holds the blackout. Protocol v3.2 already puts instrument forensics first. With the publicly known blackout weeks fixed in the protocol beforehand, it remains a fair forward test of counts-based primaries.
4. **The 2005–2008 web traffic data of *The Internet Trap*,** if the owner still holds it. A different platform type and decade, untouched by this program, and it would let the paper test its own correction of the 2018 chapter instead of deferring it.
5. **YouTube.** The owner named it (§2z-dt); `tmp_youtube_2022plus_extract.json` sits in the repository root and I have not opened it. Its status belongs in the ledger before anything else.

Decision rule for the venue, fixed now. PNAS if the size exponent and at least one of persistence or D confirm on at least two new ladders. Otherwise the paper is a benchmark-and-methods paper with a reported development pattern, and goes to PNAS Nexus, Science Advances, EPJ Data Science or the Journal of Quantitative Description. A failed primary is reported at equal prominence either way.

### Phase 4 — the paper

- **4.1 The argument [owner].** My recommendation: lead with what is general and not mechanical, and make random growth the method. In one sentence: on every platform measured, size does not protect the leaders and turnover follows from the hierarchy's slope, so a durable hierarchy needs no entrenchment; against that benchmark, losses outlast gains. The owner chose the present title on 2026-10-21; I flag once that it advertises the part of the paper that the paper itself calls close to an identity. If the confirmation does not support the asymmetry, the present frame is the right one.
- **4.2 Structure.** Three figures and one table.
  - Fig. 1: the phenomenon (as now, decluttered).
  - Fig. 2: the benchmark. A schematic of the balance; the size exponent on every ladder beside firms; turnover against slope. The two identity panels move to the SI.
  - Fig. 3: the departures, development and confirmation side by side, every ladder.
  - Table 1 becomes a dot-and-interval figure or a table of numbers with intervals, on the reference model, every ladder.
  - To the SI: the zoo of heterogeneous forms (one paragraph stays), Gomez's decomposition, durability time scales, the movement gate, Instagram, lock-in.
- **4.3 Prose.** Draft for the owner's rewrite: about 27 words a sentence, first person plural, at most four numbers in the abstract, one claim per paragraph. The exemplar counts in §2z-dl set the targets.
- **4.4 Data and code.** A frozen snapshot with a DOI; the Wikipedia ladder deposited whole; Reddit community-week aggregates deposited if the owner agrees (they hold no user data; the owner's current rule is not to redistribute, §2z-dh); Facebook as aggregates and Page IDs. One command regenerates every number and figure from the deposited panels.
- **4.5 Submission items.** Authors and contributions; classification; cover letter; suggested referees from rank-based diffusions, wealth dynamics and platform research; the AI-use statement brought up to date, including this model; page references to the 2018 chapter.
- **4.6 One referee round** on the finished manuscript, by models that have not seen earlier versions, then the owner's rewrite, then submission.

## 6. Sequence and dependencies

| phase | needs | rough size |
|---|---|---|
| 0 | nothing | 2–3 sessions |
| 1 | T9 mounted; Codex for 1.1 | 5–8 sessions; the comments jobs are the slow part under the no-swap rule |
| 2 | Phase 1.1 and 1.3 done | 3–5 sessions |
| 3 protocol | Phases 1–2 done; owner decisions on datasets | 2–3 sessions, plus acquisition time and a working drive |
| 3 run | owner's word for each dataset | one pass per dataset |
| 4 | Phase 3 scored | 3–4 sessions, then the owner's rewrite |

Phase 0 can start today. Acquisition for Phase 3 can run beside Phases 1–2 if the owner approves it early, since acquiring does not unseal.

## 7. What I would stop doing

- Further referee rounds before new evidence (section 2.4).
- New heterogeneous-growth forms fitted to persistence or D. Three have failed; the next one is calibrated to different moments (2.1–2.3) or not built.
- Work on Facebook's 86 weeks beyond 1.5. The panel cannot carry year-apart statistics and cannot grow.
- The count-identification proof line (§2z-bp recommended stopping; the owner has not ruled). It does not serve the paper.
- Package-track work until the paper's model is settled.

## 8. Decisions for the owner

1. Adopt this plan as the working agenda, in whole or by phase.
2. Whether Phases 0–2 count as the last of the "juice", so that protocol work and acquisition for Phase 3 may begin.
3. Which Phase 3 datasets to acquire: Wikipedia 2015 onward; Reddit before 2018-12; Reddit subreddit metadata; and whether the 2005–2008 web data and any YouTube data exist and may be used.
4. Drive status: whether the replacement for the WD has arrived (§2z-ao), and when T9 will be mounted.
5. The paper's argument and title (4.1), after Phase 3 or now.
6. Whether the reference model, if it passes 1.3, replaces the moving-home stack as the paper's benchmark.
7. Whether Reddit community-week aggregates may be deposited.
8. Codex's role: the blind re-implementation (0.5, 1.1) as the next `QUEUE.md` row.
