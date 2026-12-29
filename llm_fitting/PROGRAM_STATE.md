# Program state — one-page orientation

**As of 2026-12-29** (pointers to §2z-eg..§2z-eh added on 2026-12-29; pointers to §2z-ec..§2z-ef added on 2026-12-19; pointers to §2z-ea and §2z-eb added on 2026-11-26; pointers to §2z-dx, §2z-dy, and §2z-dz added on 2026-11-25 and §2z-dw on 2026-11-10; the paragraphs on §2z-da … §2z-dv date from 2026-10-18 to 10-22 and the rest from 2026-10-13 to 10-15). This page is a digest for starting a session quickly.
It goes stale; MODEL_STATUS.md is the record and wins every disagreement.
A session that finds this page out of date says so and corrects it in the
same commit as its own record entry. It is rewritten whenever the owner
adopts an agenda, re-freezes a spec, or a dataset changes status in
`EXPOSURE_LEDGER.md`.

## Where the program is

The owner is restarting the program in two phases (direction of 2026-10-11):

1. **Development on data already seen** — go as far as possible on the
   DEVELOPMENT panels toward the best trade-off between reproducing the
   stable rank-size structure, predicting individual endpoint movement, and
   parsimony.
2. **Evaluation on new data** — the Reddit 2023-01..2024-06 archive
   ("bridge") and Wikipedia pageviews, each under a protocol frozen before
   any contact.

Agenda status: §2x (2026-07-05) is the last agenda the owner adopted, and
most of it is done. Two proposals for what comes next were written
independently on 2026-10-08 and neither is adopted:
`RESEARCH_AGENDA_2026-10-08.md` (recorded in §2z-af) and
`RESEARCH_AGENDA_CLAUDE_2026-10-08.md` (§2z-ai). Read both before proposing
work; do not treat either as binding until MODEL_STATUS records an adoption.
Adoption sets priorities and any registered plan. Measurements and
diagnostics on DEVELOPMENT data do not wait for it.

**The working agenda is
`RESEARCH_AGENDA_MOVEMENT_TO_STRUCTURE_2026-10-12.md`, adopted by the owner
on 2026-10-13 (§2z-bp).** Its question is whether movement and turnover
measured without the ladder explain the ladder. It replaces Phase 2 of
`WORKPLAN_CLAUDE_2026-10-12.md`, which was adopted on 2026-10-12 (§2z-aq,
§2z-ar), narrowed the two October agendas and replaced §2x; Phase 1 of that
plan is complete and its results are listed below. Claude leads and Codex/Astra
validates independently under `coordination/PROTOCOL.md`; Codex's tasks
are in `coordination/QUEUE.md`. Phase 1 has no model code and no candidate
gate evaluations. Phase 1 results so far: §2z-as (A5), §2z-at (A4), §2z-au
(A1, A2), §2z-av (A3), §2z-aw (A7, follow-ups added to the plan), §2z-ax
(Codex's V1, the gate as an instrument), §2z-ay (A8, reversion switched
off: the home both pulls endpoints back, which the data contradicts, and
holds the ladder, which it needs), §2z-az (the card under two seedings),
§2z-bc (Codex's V2: independent simulator, recovery, planted mechanisms)
and §2z-bd (what V2 changes in the entries before it), §2z-be (the debate
on candidate 2, closed), §2z-bf (A9: lasting variance over the ladder's
local slope is close to constant across ranks), §2z-bg (Codex's V3:
endpoint scores at nominal rows; a timing discrepancy in the gate's
conditional simulator, flagged for the owner). §2z-bh (A10: the
variance–structure relation both ways; it holds in shape with noise
handled, and what it lacks is an independent measurement of its one
constant; its "factor of three" against carrying the ladder forward and
its reading of 1/g as an adjustment time are corrected in §2z-bk).
§2z-bi (Codex's review R1 of the D1 document), §2z-bj (Codex's
independent recomputation of the variance–slope correspondence, its
review of A10, a proposed agenda and three proof targets), §2z-bk
(corrections after both reviews: A10's holdout comparison, A4's
half-sample reliabilities), §2z-bl (the proposed next phase: PROPOSED,
not adopted), §2z-bm (Codex's first proof result: the instantaneous
variance of the ladder formula is not identified from weekly data in
general) and §2z-bn (Claude's review: no gap found; the consequence is to
measure matched finite-horizon moments and crossings instead).
The per-endpoint export for Codex's V3 (A6) is on `main`.

**Where the adopted agenda stands (§2z-bq, §2z-bs, §2z-bt).** Its first
deliverable, one protocol for steps 1 and 2, was drafted, reviewed by Codex
(R4: six findings, all accepted) and revised to v2 before anything ran:
`MTS_PROTOCOL_STEPS_1_2_2026-10-13.md`, with `balance_accounting.py` and
`mts_step1.py`. What the review settled: a regression on earlier levels
does not identify what holds the ladder; the reordering gain is not local
time; the protocol's last section is a feasibility screen, and
identification of slopes is claimed only if Codex's planted study (V4)
recovers held-out slopes.

**Step 1 has run (§2z-bu; `runs/2026-10-13_M1_balance/REPORT.md`).** Codex
does not read that entry or folder until its V4 recovery map is committed, so
its numbers are not repeated on this page. In words: the constant of §2z-bf
was measured a second way and agrees; incumbents slide against the current
top K at a common rate on all three panels; no return toward own level at a
year; flow and shape change are not small; and the protocol's feasibility
screen for predicting slopes FAILED on all three panels, so by its own rule
the result is a stated requirement and not a model. Next: Codex's V4, then a
decision on how step 3 is posed with flow and shape included.

**Step 1's reading is corrected (§2z-bw).** A self-review the owner asked for
found that block means shorten the reordering gain and not the slide, which
the protocol had not allowed for. Two readings of §2z-bu are withdrawn as
stated and the simple balance is nearer to closing than it said; no number
changed and the screen's scores stand as scored. The entry registers a
prediction for V4 and is under the same blind. The factor goes into the
protocol's next version after V4.

**A second measurement, M2, has run (§2z-bv;
`runs/2026-10-13_M2_entrants_shape/REPORT.md`).** The owner asked for it: who
the entrants to the top K are (new endpoints or returning ones), and where
and when the ladder's shape moves, with one date registered beforehand from a
chart the owner supplied (28 June 2021, both Reddit panels). It depends on
step 1's output, so Codex is blind to it on the same terms and its results are
not repeated on this page. It bears directly on how step 3 is posed.

**Codex's V4 has run and is merged (§2z-bx; review §2z-by; 2026-10-14).** All
1,200 cells ran. The slope map as the protocol wrote it recovers held-out
slopes in none of the ten planted worlds; signs of return toward an
endpoint's own level also appear in walks with persistent noise; interval
coverage could not be adjudicated. Claude's review reproduces the headline
numbers and adds three things: the prediction registered in §2z-bw failed in
size; V4's classifier puts the real step 1 results far outside every planted
world, because all ten are stationary and the data are not, so V4 gives no
mechanism reading of the data; and on Reddit's calmest year the incumbents'
slide is 10–25% above a lasting reordering rate measured without an
averaging factor. Step 3 as the protocol wrote it has no license. **The blind
is lifted**; queue row R5 asks Codex to review step 1, M2, the correction and
this reading.

**Since V4: external evidence, two data checks and the replenishment test
(§2z-bz to §2z-cc, 2026-10-14).** The date registered in §2z-bv is confirmed
from Reddit's own post, and the daily panels show the June 2021 step starting
on 23–24 June, before the archive's file boundary, which is not its cause
(§2z-ca). One week of the submissions panel is damaged; Reddit weeks now have
a flag list in `instrument_eras`, opt-in only (§2z-cb, owner decision). The
replenishment test (§2z-cc) splits the incumbents' slide exactly: entry net
of exit is 29–41% of it on comments and 8–19% on submissions, and what is
left agrees within about 12% with the lasting rate from reordering and from
variance. But mean change depends on rank among named endpoints, so
"diffusion and entry and nothing else" is too simple: a candidate needs
growth that depends on size and can change in time.

**The balance as a rate law (§2z-cd to §2z-cg, 2026-10-14).** On the
persisting endpoints, the rate of change of the ladder's shape at rank k is
the gain from crossings at the boundary, σ_k²/(2S_k), minus the mean slide of
the named endpoints above k. With same-year slides it accounts for the
ladder's change at every rank tested, on two metrics, in yearly and
half-year pairs (slope 0.76–0.88, correlation 0.90–0.94, sign right wherever
a change is predicted, including three reversals of the comments head). That
form is an accounting of change by named movement with a theory of the
boundary, not a forecast: the centre's change cancels (§2z-cg qualifies
§2z-cd). As a forecast from the year before, by the law or by pushing raw
movement through the ladder (§2z-ce), it works on submissions, where the
drift by rank persisted after 2020, and fails on comments, where it turned
every half year. Forecasting structure is forecasting the drift by rank; what
sets that drift is the open question. Forecasts of the 2023 ladders are fixed
in a draft protocol (§2z-cf). None of this is reviewed by Codex yet. A change in drift by
rank the size of the slide is detectable within weeks in large strata and
months at the head (§2z-ci); on comments drift by rank has an annual cycle,
so detection needs a seasonal baseline first.
The owner's framing (§2z-cj): the paper can be agnostic about what sets the
drift by rank. The owner's context (§2z-ck): the platforms are mature. Under
the rate law falling entry steepens a ladder (on comments entry holds it
flat); it puts Reddit outside the premises of Codex's finite-age theorem; and
it makes a community's age a rival to its size in explaining why volatility
falls with size.
**The boundary theory by rank (§2z-cm).** The law's one non-accounting part
is that crossings at a rank's boundary return lasting variance over twice the
local slope, predicted rather than measured. On comments that holds at every
rank from K/64 to K (0.98–1.22 of prediction) and, post hoc, start by start
through 2020–2022 (correlation 0.94). On submissions the variance estimates at
the head are too noisy to test it; the body holds. Once one-time constants are
removed, the slide of whoever holds a rank equals the cohort's. The theory
note `BALANCE_LAW_THEORY_NOTE_2026-10-14.md` relates the law to stochastic
portfolio theory (its stationary form is Fernholz's gap identity) and drafts
the paper's argument for the owner.
A second variance estimator (a variogram) gives the same verdict on comments
(crossings 0.85–1.01 of prediction) and leaves submissions' body at 0.7–0.8
and its head unmeasurable (§2z-co). Seasonal forecasts fail on comments: its
head does not move by season at the half-year scale. On submissions the law
forecasts no better than repeating the ladder's own last change, so the paper
should claim explanation and counterfactual, not superior forecasts (§2z-co).
Split exactly by half-year, crossings return a steady 0.08–0.11 log units on
comments at every rank while members' drift by rank swings; the comments
head's one gain (about March–September 2021) was broad, not a few
communities (§2z-cr). Planted checks: the boundary test is robust to heavy
tails, jumps and drift types, and rises above 1 when volatility types are
still sorting (§2z-cq).
On Facebook pages (Era A) the boundary theory holds too: crossings at K/16 … K
are 0.77–1.17 of prediction, at rates about twice Reddit's (§2z-ct). A quarter
of movement after June 2021 does not forecast the next year better than the
ladder's own trend (§2z-cs).
At a given rank the boundary ratio does not depend on K (an algebraic property
of the estimator, §2z-da), and comments holds with 13-week blocks at 5 of 7
ranks; submissions crosses only 0.61–0.72 of prediction at ranks
of about 300–600 by every estimator, not explained by neighbours moving
together (§2z-cu, §2z-cv). Rank-only dynamics fail the boundary test (ratios
2.4–3.6), so its agreement on the data is not automatic (§2z-cv). In an index of geometric-mean activity, the top 78 submissions communities
went from 51% to 35% of the top 5,000 in 2019–2022, and their movement sustains
16%; comments is near balance (§2z-cw). In arithmetic shares of karma the fall
is the same, 50.2% to 34.0% (§2z-da). Paper materials for the owner, none adopted:
`PAPER_FRAME_DRAFT_2026-10-15.md` (title, significance, abstract, captions),
`REVIEWER_QUESTIONS_2026-10-15.md`, figures in `runs/2026-10-15_figures/`.
On Instagram, through the §2z-c censoring apparatus (presence 0.5 and a
present-weeks permanent rank, both opt-in), crossings are 0.94–1.12 of
prediction at K/16 … K. Planted censoring worlds show the "a"-query layers
leave the test unbiased; the matching-post count carries 23–41% of the
movement (its reading as a bound on caption drift is WITHDRAWN, §2z-da); the
per-post panel is too noisy to confirm (§2z-cx).
Ex ante lock-in forecasts from movement discriminate who stays in a top set on
all four ladders (Brier 13–21% below constant turnover, but slightly worse
than a logistic on rank on all four, §2z-da) but under-forecast staying; block-scale heavy tails are the planted
mechanism, and an outcome-free empirical-shape forecast halves the
under-forecast (post hoc) (§2z-cy, §2z-cz). The evidence packet is
`EVIDENCE_PACKET_2026-10-15.md`.

**Three external critiques and what they changed (§2z-da, 2026-10-18).** The
reviewers were gpt-6-astra (Codex CLI), Fable 5.1 and a fresh Opus 5.5, all
read-only (`runs/2026-10-18_external_critiques/`, with `SYNTHESIS.md`). Their
shared verdict is that PNAS would not send the paper out as it stands, for
three reasons:
- two half-papers;
- no load-bearing result both non-mechanical and out of sample;
- claim language ahead of the numbers.

Nine statements are corrected. Whether model A's personal home is contradicted
by §2z-ay and §2z-bu is the owner's question for the paper. The boundary test
is a near-identity for level diffusion (cumulant expansion, theory note §8).
It establishes level-space movement and rejects rank exchange; it does not
pick a mechanism.

New measurements:
- the statistic splits exactly into a later reordering plus a composition
  term (+25–35% on Reddit, −30% on Facebook). On one survivor population the
  ratios barely move;
- submissions' own slide profile, planted, does not explain its 300–600
  shortfall;
- lasting volatility is nearly independent of size (β 0–0.09, against about
  0.2 for firms);
- June 2021 against placebo years: the submissions head's fall is not
  distinguishable from its slide in mid-2022 (X1 FAIL). The next tier of
  submissions, the comments head and the same 78 communities' comment activity
  all rose that summer, unlike in any placebo year.

The working draft frame is `PAPER_FRAME_DRAFT_2026-10-18.md` (not adopted).

**Working frame** (2026-10-18, after the model build):
`PAPER_FRAME_DRAFT_2026-10-18c.md`. It consolidates three things: the B
spine, "size does not protect", and the model and momentum. The outline
`paper/pnas_outline_v2.tex` is revised to six Results sections and compiles.

**The PNAS push (§2z-dg, 2026-10-18; owner decisions in the §6 addendum).**
- **Title direction (owner):** how churn creates and maintains the
  hierarchy. The model's core is in the main text.
- **The working text is `paper/pnas_draft.tex`,** a full draft; the frame
  is `PAPER_FRAME_DRAFT_2026-10-18d.md`.
- **New results:**
  - turnover at every scale = E[1 − e^(−D⁺/S)] (post hoc exact form; all 48
    cells 0.82–1.18), so the top turns over fastest;
  - the exponent is robust except submissions;
  - the model's lasting core builds the hierarchy from equality with
    steepness σ²/(2s̄);
  - "momentum" is persistent decline in participation: a shared trend on
    submissions, community-specific on comments;
  - displacement is steady, and the members' decline moves concentration.
- **Model:** the frozen moving home FAILS the long submissions gate (0.246
  against A 0.188). The V4 variance error is corrected in the opt-in
  `movinghome_vp`.
  - The corrected arms are all within 0.03 of A on both long panels
    (RDM′ 0.183 / 0.130 against A 0.188 / 0.123). The gate cannot see the
    lasting process, so the model's case is structural.
  - A6 out of period: one-year retention within 0.02–0.04; neither model
    forecasts the fall of the head.
  - A9: joint three-ladder ratio 0.94 (0.86–1.04).
  - A code error in the first `movinghome_vp` runs (no drift) was found and
    corrected (§2z-dg §6).
- **Round 3 (§2z-dh):** three referee models reviewed the manuscript
  (desk reject / send out / send out, none enthusiastic).
  - Null worlds now separate automatic statistics from discoveries:
    size-blindness exposes the top; persistence and the flattening balance
    are not random growth.
  - Manuscript v2. Title, at the owner's direction that it be on where the
    durable hierarchy comes from when churn is so high: "Constant turnover
    holds up the durable hierarchy of online attention".
- **Bridge protocol v3.1** adds P5–P7 (owner: "Yes, add them"). NOT
  adopted.
- **After round 3 (§2z-di):**
  - Persistence holds in comparisons that exclude the 2020 surge (+0.13
    to +0.16) and in comparisons that exclude the July 2021 capture
    change (+0.07 to +0.14). None excludes both; that is P5 on the
    bridge.
  - Data-availability statement drafted. CrowdTangle: aggregates and
    Page IDs only (the IDs await the owner). Reddit: communities may be
    named, and the data are not redistributed (owner, §2z-dh §10).
  - The owner said "the protocol looks fine". The bridge stays sealed
    until the owner explicitly names it for opening.
- **Round 4 (§2z-dj, 2026-10-19):** three referee models; all say send
  out, without enthusiasm.
  - Withdrawn as discoveries: flattening (c/s̄ = S*/S); "size-blindness
    exposes the top" (it is the head's flat slope; 20-seed calibrated
    worlds); the raw size exponent as a comparison with firms.
  - Standing: persistence; the balance as where the hierarchy comes
    from (30-year counterfactuals); the head's fall in participation.
  - Manuscript v3 (7 pages). Title "How constant turnover holds up a
    durable hierarchy of online attention", owner to confirm.
- **Round 5 (§2z-dk, 2026-10-19):** all three referees say send out,
  without enthusiasm.
  - Net of the universe's replenishment, turnover holds up comments but
    pulled the submissions head down.
  - R9: geometry isolated, +0.06 head turnover from the ladder.
  - R10: persistent decliners carry 40–60% of the slide's excess over
    random growth, which unifies mechanism and discovery.
  - Manuscript v4; title "How a hierarchy of online attention outlasts
    its members" (owner to confirm).
- **Literature and design reviews (§2z-dl, 2026-10-19; planning only):**
  eight reports, four tasks × {GPT-6 Astra, Opus 5.5}, with a verified
  synthesis (`runs/2026-10-19_literature_and_design_reviews/SYNTHESIS.md`).
  - The question and its qualitative answer precede the paper in the lead
    author's *The Internet Trap*, ch. 5. It must be cited and contrasted:
    there, size dependence was steep and the top ten was stable.
  - At the measured σ and S, homogeneous random growth predicts a shape
    that outlasts lasting membership by about eight times on both ladders
    (relaxation 13–31 years). Comments follow it; the submissions head's
    fast fall is the departure (GLLM's problem), and persistence is the
    candidate channel.
  - Next analysis (R12, not run): spread of mean growth from
    autocovariances, a calibrated heterogeneous-growth world, and
    recovery under it.
  - R11: entry and exit were counted twice in the model's drift. The
    corrected model matches the comments body; the head is still 37–41%
    flatter.
- **Owner directions and manuscript v5 (§2z-dm, 2026-10-20; IN PROGRESS).**
  - **The owner adopted the GLLM frame,** and set the horizons: 1–2 years
    for communities, 5 for the system, decades only as model-implied rates.
  - **Durability is presented as a property of homogeneous random growth.**
    It is a contribution to platform research, stated without claiming
    novelty.
  - **Correction to §2z-dl:** the submissions head's fall follows the rate
    law with its measured slide. What changed after 2020 was the slide
    itself. Out of period, both heads' 2022 shares fall below the
    homogeneous model's 5–95% band.
  - **v5:** 7 pages, 4 figures, Table 1 of models × facts, and a 13-page SI
    with the model atlas.
  - **R12** (calibrated heterogeneous growth) is registered with amendments
    A1–A2, and its code is ready (`r12_hetgrowth.py`, `run_r12_r13.sh`).
    R12, R13c and R13d are BLOCKED until `/Volumes/T9` is mounted.
    _[Superseded by §2z-dn: run 2026-10-20.]_
- **R12 and R13c–d (§2z-dn, 2026-10-20; exploratory, registered
  expectations; complete, with its completion addendum).**
  - **Standard heterogeneous growth does not explain the departures.**
    - Fixed, AR and factor forms were calibrated by indirect inference
      (A2–A4). Even calibrated to the persistence, they reproduce at most
      three fifths of it.
      _[Restated by §2z-do/§2z-dp: by gap. At 52 weeks on comments the
      fixed form matches, with a lag profile of the wrong shape.]_
    - The optimum is near s 0.5 (a post hoc extension confirms it), with a
      poor fit.
      _[§2z-do G26: not established on comments, and within noise on
      submissions. The fit is rejected by about 6 SD per moment on
      submissions and 11 on comments. §2z-dq: re-estimated jointly with the
      passing swing, the fixed form fits on submissions.]_
    - They give no faller/riser asymmetry, and the wrong rank pattern: the
      data's persistence lives below the head.
      _[§2z-do G15: every form gives a reversed asymmetry, −0.04 to −0.10.]_
    - They close about a sixth of the 2022 head-share gap, which cannot be
      told from none (fixed 0.504, matched control 0.533; observed 0.356).
      On comments, fixed differences move the forecast away from the
      observed share (0.613 against matched control 0.574; observed 0.505).
    - **Recovery on comments:** head lasting variance +79%, β −0.015 at the
      persistence-sized spread (R12-5 FAIL there; PASS on submissions).
  - **What persists is decline.** Scale dependence in volatility is weak;
    the head's fall is a shift in its drift after 2020. Next candidate
    (owner's call): mirrored GLLM type switching, with a decline state.
  - **Recovery.** At the spread the persistence calls for, the head's
    lasting variance is overstated by a fifth and β is raised by 0.02.
  - **Open caution.** With nothing planted, the estimator returns β 0.069
    for a true 0.126 on comments; that needs a proper recovery study.
  - **R13:** two-year turnover is 1.6× the one-year (R13-1 PASS). The
    quantiles of change rise only 1.2–1.6-fold over a 64-fold range of rank
    (R13-2 FAIL as written; the funnel is the extremes).
  - **Memory rule (owner, 2026-10-20): no sustained swapping.** Heavy jobs
    run one at a time, from the lean universe cache (`r12_cache.py`,
    checked exact), under `r12_safe_run.sh`.
- **Referee round 7 (§2z-do, 2026-10-20; planning) and R15 with
  manuscript v6 (§2z-dp, 2026-10-20).**
  - **Core result restated.** The hierarchy outlasts its members *when*
    the leaders' decline stays near the steady crossing gain (about 0.2 a
    year at the comments head). When the decline jumped, it flattened
    within the year: the comments head by 0.46 in 2019–20, the
    submissions head by 0.62 over 2019–22 (D1).
  - **The separation of time scales is modest.**
    - Gross, it is 2–4 at the comments head and 1–2 at the submissions
      head (D4).
    - Homogeneous growth makes the composition term negative, while fixed
      growth differences give it the data's size (D5). Net of it, the
      factor is about 1 and a half, which is the homogeneous reading.
  - **Persistence survives the platform factor** once loadings are shrunk.
    Unshrunk 2019 loadings are noise, and their "removal" of submissions
    persistence is an artefact (D3).
  - **R12 worlds:** a quarter to two fifths of a planted spread reaches
    the statistics, because of the drift by rank and conditioning on rank
    and survival. The realized spread among survivors is about 0.3 (D2).
  - **GPT-6 Pro** reviewed v5 for the owner: send out, not with
    enthusiasm. Its points are in `SYNTHESIS_R7.md` (addendum P1–P13).
  - **Tier 3, waiting for the owner:**
    - the joint R12 re-estimation;
    - the A1 runs;
    - R14 (decline state);
    - comments β recovery;
    - the capture audit;
    - the durability comparison rebuilt in the calibrated model.

    _[Done in §2z-dq (R16), on the owner's instruction of 2026-10-21.]_
- **R16, the Tier 3 analyses, with manuscript v7 (§2z-dq, 2026-10-21;
  exploratory, registered expectations; R16-G post hoc, registered before
  its run).**
  - **Persistence as such is not the departure.** Fixed growth differences
    estimated jointly with the passing swing, with a smaller spread at the
    head, reproduce it: +0.15 against +0.17 on submissions, where the form
    fits; +0.11 against +0.15 on comments. R12's "at most three fifths" is
    withdrawn.
  - **The departure is the asymmetry.**
    - Every symmetric form makes gains persist too.
    - A skewed decline state (a quarter of communities, half-life four
      years) gets the asymmetry's sign on both ladders, but little
      persistence.
    - The two together do not combine (R16-G).
    - No form forecasts the 2022 head shares.
  - **No separation of time scales.** In the calibrated model the head's
    shape responds to a step in decline after about a year, with a time
    constant of 0.7–1.0 times the membership e-folding time, robust to the
    lasting variance. Durability is the balance, not a slow transition.
    _[Revised in §2z-ds: over ten years the ratio is 1.5; "no large
    separation" stands.]_
  - **Capture.** None of the head's fall sits at the archive's file
    boundaries, including July 2021. The audit detects a 1% within-file
    gradient, and banned or collapsed communities do not matter.
  - **The objective is calibrated.** Under correct specification its 95th
    percentile is 15–29. The calibration cannot tell fixed from decaying
    differences.
  - **Size exponent.** Nearly unbiased on comments (0.13 stands). The
    submissions value is undetectable.
  - **Next:** referee round 8.
    _[Done: §2z-dr. All three say send out. The asymmetry restated: declines
    persist about twice as strongly as gains, relative to homogeneous growth.
    Tier 1–4 plan in `runs/2026-10-21_external_critiques_round8/SYNTHESIS_R8.md`;
    owner to choose. The owner chose Tiers 1–3 (2026-10-21): §2z-ds.]_
- **R17, round-8 Tiers 1–3, with manuscript v8 (§2z-ds, 2026-10-21;
  exploratory, registered expectations; owner: "do all 3 tiers").**
  - **The asymmetry is the departure, now banded.** D = p_fall − p_rise
    (bottom and top tenths of year-apart changes, stratum-demeaned, gap 13):
    +0.22 [0.18, 0.25] on submissions and +0.13 [0.12, 0.15] on comments,
    positive in every split; homogeneous growth gives −0.07 and −0.05, so
    declines persist about three times as strongly as gains. On submissions
    it lives below the head. Symmetric fixed differences give D < 0; a
    skewed decline state gives the sign (+0.03, +0.13). On item counts
    D is +0.10 on both ladders.
  - **Fixed differences are rejected once calibrated.** The joint grid past
    its edges moves the optimum a little (objectives 29 and 439). Under
    correct specification the 95th percentile is 18 and 22, so the form is
    rejected on both ladders, mildly on submissions. The estimator does not
    invent heterogeneity from a slow swing (20/20 fitted with none).
    Trading part of the spread for a decline state fits as well and keeps
    D negative (−0.05, −0.02): no calibrated form gives the asymmetry.
  - **Time scales revised.** Over ten years the head's lasting shape follows
    a step in its decline with τ 6.6–6.9 yr, 1.5 × membership (R16-F's
    0.7–1.0 withdrawn: five blocks were too short). A step in volatility
    barely moves it (the GLLM contrast). No large separation of time scales.
  - **Table 1 by one code path.** The submissions crossing ratio is 1.04 on
    the universe frame and 0.80 on the full panel (registered), so the
    shortfall depends on communities outside the frame.
  - **Bridge protocol draft v3.2** adds P8, the asymmetry on item counts.
    Not adopted; bridge sealed.
  - **Next:** owner's choice: another review round, or GPT-6 Pro on v8.
- **Round 9, the reframe and R18 (§2z-dt, 2026-10-21).**
  - **Astra, three iterations:** 6 → 7 → 7.5/10 on the Reddit-led v8.x.
  - **The owner's reframe:** a general paper on attention dynamics on digital platforms, Facebook pages central, YouTube and Wikipedia to come. Title "Random growth accounts for turnover among the leaders of online attention" (owner to confirm).
  - **Astra on v9.0:** 7/10, with easy edits made.
  - **R18, the paper's model fitted to Facebook.**
    - It reproduces the crossing law, the leading page's churn and the stable ladder.
    - It turns the head over too slowly and gives it too large a share.
    - Table 1 is now a two-platform table of the same worlds.
    - _[Revised in §2z-du: at the two-step size exponent and with medians, the head share is still too large (0.28) and the head still too slow (0.255); the Facebook persistence excess holds only at the 8-week gap.]_
- **Round 9, Opus 5.5 track; R18-B, R18-C; the level-sum correction (§2z-du, 2026-10-21).**
  - **Opus scores:** 6 → 6.5 → 6.5/10 on v9.1–v9.3, "7 with the three fixes", which v9.4 makes. The referee puts the ceiling within the current data and constraints at about 7.
  - **Facebook under the common model** (seven arms, two size exponents). The model reproduces the crossing ratio, the leading page's churn and a stable ladder. Its head turns over too slowly (0.21–0.255 against 0.31) and holds too large a share (medians 0.28–0.32 against 0.23). The shortfall tracks a starting head more spread than the data's (4.30–4.32 against 4.04). A run from the data's own head was not made.
  - **Facebook persistence:** above every world only at the 8-week gap. D_FB lies above every world's range, but its own interval includes 0.
  - **Extreme simulated weeks.** The passing swing's t innovations, scaled by the unit's amplitude, give 1–4 of 20 runs a week far above anything observed. Every level-sum statistic is now summarized by its median over runs.
    - Reddit forecasts: 0.512 and 0.569 by median, against 0.537 and 0.597 by mean.
    - The selection baseline is about 4%, not 5%.
    - Two readings about fixed differences are withdrawn.
    - The retrospective exposure form comes close to the comments head's 2022 share.
  - **Asymmetry:** described by secant slopes, "extreme declines behave as lasting, extreme gains as transient". The Discussion offers the hypothesis that gains arrive as transient surges and losses last.
  - **Next (owner):** see §2z-dv, which ran items 2, 3 and 5 and adopted the owner's title.
- **R18-D, R19, R20 (§2z-dv, 2026-10-22; owner: "do the light fb rerun", "do the fading surge model", Reddit sims at Facebook's settings; sealed data closed "until we've squeezed every last ounce of juice from what we have").**
  - **Title (owner's):** "Turnover within digital platforms closely matches random growth models".
  - **Facebook from a matched starting ladder** (one scalar, c 0.96): the head's turnover is in range (0.275 [0.24, 0.33] against 0.315). The shortfall was the starting state. The 219-over-54 ordering still fails. Table 1 now uses these arms.
  - **Reddit at Facebook's settings and dates:** excess persistence over its own matched control is 0.06–0.15, against Facebook's 0.01–0.06, and D_FB is +0.18 and +0.11 against +0.05. The cross-platform contrast is now like for like.
  - **Boosts that fade** (calibrated only to the skew of single changes).
    - On Reddit they fade over one to three years. On the fixed differences they turn D positive by ending the largest gains' persistence, but not the declines'. They lower year-apart persistence.
    - "Surges sufficient" is NOT met, robust to the post hoc half-life extension.
    - On Facebook they move D toward the data's (+0.05 and +0.01 from two starts), weakly identified.
  - **Open for the owner:**
    1. sealed confirmation, when the owner decides (P8 to gain secant slopes and tail skew);
    2. the lighter-tailed swing (explained, not run);
    3. a joint re-estimation of fixed differences with boosts present;
    4. a longer Facebook history;
    5. comments in Table 1.
- **Takeover assessment and plan (§2z-dw, 2026-11-10; PLANNING ONLY, nothing adopted, nothing run).**
  `TAKEOVER_ASSESSMENT_AND_PLAN_FABLE_2026-11-10.md`, by a new model at the owner's request.
  - **Reading:** the manuscript's ceiling is evidence, not text. No further referee rounds are proposed until new evidence exists.
  - **Proposed order:** a number manifest and reference audit; a blind re-implementation of the headline estimators; a reference model of about ten scalars; bounded innovations and a deconvolved starting ladder; third-moment measurements of the asymmetry; then one frozen protocol run once on several new ladders (Wikipedia from 2015 first), and the paper rebuilt around what is confirmed.
  - **Waiting for the owner:** the eight decisions in the document's section 8.
- **Common Rank-Diffusion model Stages 1–4 (§2z-dx, 2026-11-25; EXPLORATORY DEVELOPMENT, opt-in only, nothing adopted, zero sealed contact).**
  `llm_fitting/common_rankdiff.py`, `tests/test_common_rankdiff.py` (9/9 passing; full suite 592 passed, package 8 passed, legacy guard 14/15 churn 0.013), full atlas & report in `llm_fitting/runs/2026-11-25_common_model/REPORT.md`.
  - **Stage 2 (11 scalars, `asymmetry=False`):** closed-form moment-identified core fixing V2 temperament bias, rank-20 drift freeze, `expm1` blowups, $c=0.96$ starting ladder, departure crossing composition (`98.9–100%`), and calendar-aligned 2-state Kalman + EB $\hat{v}_i$ endpoint forecasts (beats `no_change`, `rank_bin`, and no-EB on 16/17 cells).
  - **Stage 3 (14–15 scalars, opt-in `asymmetry=True`):** variance-conserving rank-scaled fading positive surges (from marginal $\kappa_3$ & odd excess 4th moment) + persistent entity drift $\sigma_d$ ($\text{hl}_d=156$w, from net gapped covariance) + 4-state Kalman filter. Automatically sets $\hat{\sigma}_d = 0$ on FB/IG and `0.00775/0.00774` on Reddit comments/submissions; reproduces Reddit persistence ($\rho=+0.121 / +0.145$) and out-of-moment asymmetry ($D=+0.110 / +0.089$, Comments $p_{\text{fall}}=+0.126, p_{\text{rise}}=+0.018$); beats Stage 2 on `logR CRPS` in 14/17 cells and flips Comments exploratory Gate v1 to a win (`0.105` vs base `0.132`; v1 `0.084`). Open gaps: Submissions head share (`0.59–0.68` vs `0.36`), Submissions Gate v1 (`0.43–0.53` vs `0.193`), and residual Reddit decline-run/leverage excess. Ready for a pre-registered protocol whenever the owner chooses to unseal Reddit 2023–24, YouTube, or Wikipedia.
- **External reviews (Fable 5.2 & Astra 6.2), Round 2A–2B fixes, exact frozen Gate v1 & repaired Round 3 Gold Benchmark (§2z-dy, 2026-11-25; opt-in only, nothing adopted, zero sealed contact).**
  Reviews saved in `llm_fitting/runs/2026-11-25_common_model/REVIEW_R1_{fable-5.2,astra-6.2}.md`; full Round 2–3 results in `REPORT.md` §§7–11. Full test suite **597 passed, 13 subtests passed** (14/14 in `tests/test_common_rankdiff.py`), package suite **8 passed**, sealed-data guard **PASS**, legacy FB guard **14/15, churn 0.013**.
  - **Corrections & Round 2A diagnostics:** IG $\hat{\sigma}_d = 0$ labeled unidentified at $T=52$; 20-member `0.05/0.95` quantile bug (`17.1/21 = 0.814`) fixed via `M = 39` exact $[x_{(2)}, x_{(38)}]$ (`36/40 = 0.900`); decline-state hypothesis killed by sign-preserving time-permutation null (`r2/r3` 100% explained) & near-zero 3-window mixed 3rd moment; Poisson `s_vol` placebo (`0.00–0.04` vs `0.69–0.76`) confirmed genuine volatility spread; multi-gap covariance pinned Reddit drift half-life to `hl_d = 52w`.
  - **Round 2B–3 fixes:** exact capped-exponential ($C=5$) moments + boundary-free $\kappa_5/\kappa_3$ surges + `hl_d=52w` + symmetrized pool + exact Spec-B lower bound + exact `P12` + fixed `s>=0` clamp + **within-band Bessel variogram demeaning & stratum-demeaned drift & `med_K` centering** (eliminating `-1.08` cross-tier buffer drift on Reddit).
  - **Exact frozen Gate v1 (5×20, boot 2000):** `facebook_a` S2 `0.105 ± 0.043` / S3 `0.108 ± 0.023` (4/5 vs `0.147`; ties Model A `0.103`); `instagram_hm` S2 `0.296 ± 0.216` (80% cov, 4/5); `reddit_comments_ext` **S3 `0.098 ± 0.033`** (100% cov, 5/5 vs `0.158`, beats Model A `0.123` & RDM′ `0.130`) and S2 `0.129 ± 0.071`; `reddit_submissions_long` S2 `0.346` / S3 `0.310` (error nearly halved from `0.603/0.527`; residual from 2–4× outlier kurtosis).
  - **Repaired Goal 1/2 & 2019–20→2021–22 OOP:** Exact `M=39` coverage `0.893–0.922` on FB/IG/Comments (`IG 0.893–0.900`, `pit_sd 0.281`) and `0.944–0.952` on Submissions; analytical Kalman MAE beats `no_change` & EWMA in **16/17** cells (`S3`); `logR CRPS` & fair head Brier beat `rank_bin` in **17/17** cells (`S2`); `S3` reproduces out-of-moment 10-decile hook curves, Reddit $D$, and 2021–22 out-of-period $\rho$/$D$ (`Submissions OOP rho +0.085 vs +0.102, D +0.163 vs +0.133`), plus `r = +0.81` 52w head share shifts on Submissions. Diminishing returns reached on DEVELOPMENT data; recommend pre-registering both `Common-S2` (11 sc, primary) and `Common-S3` (14–15 sc, asymmetry comparator) before touching held-out data.
- **Independent model-improvement passes by Astra 6.2 (Round 4) & Fable 5.2 (Round 5) (§2z-dz, 2026-11-25; opt-in `common_rankdiff.py` only, frozen stacks untouched, zero sealed contact).**
  Round 3 pushed at `ccb4e85`; full reports in `llm_fitting/runs/2026-11-25_common_model/{astra_v2/ASTRA_REPORT.md,fable_v2/FABLE_REPORT.md,REPORT.md}`. Full suite **605 passed, 13 subtests passed** (22/22 in `tests/test_common_rankdiff.py`), package **8 passed**, sealed-data guard **PASS**, legacy FB guard **14/15, churn 0.013**.
  - **Round 4 (Astra 6.2 — PARTIALLY ACCEPTED as new `common_rankdiff.py` default):** Adopted `_volatility_posterior` (robust conditional-median 41-point lognormal posterior, 0 new scalars, bit-identical Goal 1); rejected `_surge_direction_check` (suppressed surges on all 4 panels, killing Reddit $D$/hook). Exact frozen Gate v1: `facebook_a` S2 **`0.084`** / S3 **`0.091`** (5/5 wins, beats Model A `0.103`); `instagram_hm` S2 **`0.282`** / S3 **`0.304`**; `reddit_comments_ext` S2 `0.134` / S3 `0.124` (100% cov); `reddit_submissions_long` S2 **`0.263`** / **S3 `0.198`** (**100% cov, 3/5 wins vs persistence `0.165`**, matching Model A `0.188`).
  - **Round 5 (Fable 5.2 — PORTED OPT-IN as `scale_moment="robust"` `S2+J`, default `"variance"` bit-identical to Round 4):** Discovered universal flat `var / (IQR/1.349)^2` plateau across `h = 1..13` (signature of rare permanent jumps carrying 30–55% of lasting variance). `S2+J` (12 sc, robust IQR core `h<=13` + rare Laplace jumps `lambda_J=0.01/wk` + closed-form `jump_c`) achieved best-ever S2 Gate v1 on both Reddit ladders (`Comments 0.096 ± 0.028`, 5/5 wins; `Submissions 0.196 ± 0.103`, 3/5 wins), calibrated Comments `cov90` (`0.880–0.896`), and improved `X CRPS` and head share-shift MAE across platforms; kept opt-in rather than default because `S3-robust` degraded Reddit (`Submissions 0.266`), inherited `b_xi` misallocated jumps to FB's head (`top10 0.45, boundary 1.069`), FB/IG `cov90` became slightly under-dispersed (`0.865–0.880`), and `lambda_J=0.01/wk` is a cross-platform convention. Ready to pre-register three clean arms (`Common-S2`, `Common-S2+J`, `Common-S3`) on held-out Reddit 2023–24, YouTube, and Wikipedia.
- **Final squeeze toward a unified Common Meta-Framework: Round 6 adopted (`scale_moment="meta"`), Round 7 (Astra 6.2) & Round 8 (Claude Opus 5.5) audited & rejected (§2z-ea, 2026-11-26; opt-in `common_rankdiff.py` only, frozen stacks untouched, zero sealed contact).**
  Rounds 4–5 pushed at `e720db3`; reports in `llm_fitting/runs/2026-11-25_common_model/{astra_v3/ASTRA_R7_REPORT.md,opus_r8/OPUS_R8_REPORT.md,REPORT.md}`. Full suite **606 passed, 13 subtests passed** (23/23 in `tests/test_common_rankdiff.py`), package **8 passed**, sealed-data guard **PASS**, legacy FB guard **14/15, churn 0.013**.
  - **Round 6 (Antigravity — ADOPTED AS `scale_moment="meta"` DEFAULT):** Keeps exact variance-scale `(phi, V_xi, sigma_obs)` and, when `asymmetry=False` and lasting-variance gap `> 0.20`, splits ONLY lasting variance into the `h <= 13` robust diffusive core + rare permanent Gaussian jumps (`lam=0.02/wk`, `jump_c` +1 sc, `b_xi` clipped at `dz <= 0`), while `asymmetry=True` (`S3`) stays bit-identical to Round 4. Exact frozen Gate v1: `facebook_a` S2 **`0.089`** / S3 **`0.091`**; `instagram_hm` S2 **`0.306`** / S3 **`0.304`**; `reddit_comments_ext` S2 **`0.113`** (100% cov, 5/5 wins) / S3 `0.124` (100%, 4/5); `reddit_submissions_long` S2 **`0.178`** (80% cov — best S2 on record, beats Model A `0.188`) / S3 **`0.198`** (100% cov, 3/5). Goal 1 boundaries `0.993–1.015` across all 4 platforms; sweeps `X`/`logR` CRPS vs. R4 on Reddit.
  - **Round 7 (Astra 6.2 — AUDITED & REJECTED; KEEP ROUND 6):** Constrained affine minorant jump budget (`scale_moment="bounded"`, 13 sc S2) slightly improved FB/IG (`0.083 / 0.282`) but regressed Submissions S2 (`0.178 → 0.209`), Comments S2 (`0.113 → 0.118`), Comments CRPS at all 5 horizons, and 10/12 non-FB ladder spans. Retained diagnostic insight: Submissions 52w `cov90` (`0.923–0.935`) is an upper-tail location bias from 2019→20 head compression.
  - **Round 8 (Claude Opus 5.5 — AUDITED & REJECTED; KEEP ROUND 6):** `drift_core` (SE-gated persistent drift in S2) + `drift_rank_law` (3-tier WLS $\sigma_d(z)$) left FB/IG bit-identical and achieved the best Comments S3 Gate v1 ever (`0.087`, 5/5 wins), but regressed S2 on both Reddit ladders (`0.120 / 0.191`), regressed 9/10 Reddit `logR CRPS` cells, and blew up Submissions S3 (`0.198 → 0.260`, `T0=80: 0.427`). Retained structural discovery (D11): R6 S3's bandwise-subtracted lasting law is collinear on Reddit (5–6/7 bands clamp to zero after subtracting surges + drift).
  - **Verdict:** Clear diminishing returns on DEVELOPMENT data; **Round 6 (`common_rankdiff.py`, `scale_moment="meta"`) is the champion**, ready to commit/push and freeze a pre-registered held-out protocol (`Common-S2` primary 12 sc, `Common-S3` comparator 14–15 sc, `Common-S2-var` ablation 11 sc) before opening Reddit 2023–24, YouTube, or Wikipedia.
- **Round 9 final development push (Antigravity, §2z-eb, 2026-11-26; isolated in `round9_unified/`, zero sealed contact):** Tested five mathematically motivated extensions against Round 6: log-octave variogram weights (`inv_sqrt_h`), relative log-octave weights (`rel_sqrt_h`, which achieved a **4/4 Gate v1 S2 sweep** `0.085 / 0.301 / 0.107 / 0.152` beating persistence on Submissions with 100% cov, but failed Gold Goal 2 `X CRPS 5W/12L`, `Submissions h=52w +0.0187` from `phi→0.45`), rank-scaled S3 surges+drift (`b_surge + b_d`, eliminating D11 `0/7` zero bands everywhere and halving Submissions S3 SD, but trailing R6 S3 on 3/4 panels), pure relative weights (`rel`, `15/17` Gold `X CRPS` losses), and a `+1`-scalar two-timescale passing mode (`w_fast` at `PHI_FAST_FIXED=0.35`, cutting variogram error `< 0.6%` at every lag `h=1..52` and nailing FB/Comments `Turn10`, but losing `14/17` Gold `X CRPS` & `kalMAE`). **All five rejected; Round 6 confirmed untouched on the DEVELOPMENT Pareto frontier.**
- **Round 10 parsimony ablation, 3-panel rival benchmark & Hacker News prospective test (§2z-ec..§2z-ee, 2026-11-27 to 2026-12-18; zero sealed contact):**
  - **Suite A (§2z-ec):** 9-scalar `P4_m3_9sc` matches 12-scalar Round 6 (`−0.01%` mean all-cohort X-CRPS across 17 cells; analytical twin `C2_9sc_pure_param` `−0.19%`), with sharp degradation when dropping temperament (`A2`, `+3.26%`, quiet `+19.4%`), rank-noise slope (`P5`, Reddit structural cliff), or heavy-tail allowance (`A3`, Comments 52w head `+6.81%`). Direct `Gate v1` for `P4`/`C2` still pending.
  - **Suite B (§2z-ed):** Off-the-shelf classic models (neutral copying, Iñiguez rank flux, fixed-home AR(1)) fail badly on FB, Comments, and Submissions; two-timescale augmented rivals (`R1/R3/R4`) trail `P4` by `2.9–4.2%` on development data.
  - **Overnight diagnostics & Hacker News (§2z-ee):** Pre-registered Hacker News domains ($K=320$, `~90%` 1-week count noise; now DEVELOPMENT) passed `6/13` (overtaking exits, calibrated intervals, head jump effect, 9-vs-12 parity transported; whole-panel rival margins reversed `−1.6` to `−2.0%` and Gate v1 failed `0/5` on `github.com` churn). On development data: Fork B proved `63–92%` of 13w excess tail weight is within-outlet (ruling out static calm-vs-wild pooling) while showing `P4`'s `c_J` fails jump recovery and reproduces only `4–11%` of 52w excess tail weight; Fork C showed a `~10⁴`-leaf/horizon GBM beats 9-scalar `P4` by only `2.55%` avg with zero macro structure; volume-noise checks confirmed `85–88%` of volatility temperament survives posting volume.
- **Astra 6.3 arrow-of-time, cross-stream & calendar audit (§2z-ef, 2026-12-19; integrated on `main`, zero sealed contact):**
  - **Pure-rank arrow of time:** On identical `3,111` continuously present identities across the exact same `86` observed Mondays (`2020-11-02` to `2022-06-27`, omitting `2021-10-18`) with all magnitudes discarded, exact time-antisymmetric repetition $A = LL - WW$ is **`+4.85 pp [+2.52, +6.77]`** (Comments) and **`+3.32 pp [+1.04, +5.15]`** (Submissions) vs. **`−0.83 pp [−2.19, +0.67]`** (Facebook); native annual Reddit `+5.44/+5.39 pp` vs. `P4` `+0.57/+0.19` and `S3` `+2.69/+3.17`.
  - **Past-only cross-stream & Fork B resolution:** Strictly past-only cross-stream `D = +0.266 / +0.299` (`5/5` origins); matched-size subsequent halving risk in the other stream is **`38.5% vs 18.0%`** (`+20.4 pp`) and **`36.5% vs 14.0%`** (`+22.5 pp`; count-only `+12.8/+14.9 pp`). Holding events/outcomes fixed, full-era survival conditioning discards `65.3% / 86.9%` of squared fall weight, resolving Fork B's apparent fall-recovery paradox.
  - **§2z-dv R19 calendar fix & `heavy_lock.py` upgrade:** Fixed `r19_fbsettings.py` and `momentum_decomposition.py` from `2020-12-28` to Facebook Era A's actual start (`2020-11-02`, omitting `2021-10-18`); corrected excess persistence strengthens Reddit (`+0.087/+0.130/+0.151` RC, `+0.104/+0.128/+0.140` RS) vs. Facebook (`+0.009/+0.034/+0.059`). Upgraded `scripts/heavy_lock.py` for Apple M5 Pro (`6` slots, dynamic BLAS threads, `8 GB` swap guard, `tests/test_heavy_lock.py` 6/6 passing).
- **Lasting-variance floor bug fix (§2z-eg, 2026-12-20; `1c5ec8c`) and `≤3-year` verification, reconciliation & manuscript sync (§2z-eh, 2026-12-29; zero sealed contact):**
  - **`scale_moment="meta"` bug fix (§2z-eg):** Eliminated `+15%` diffusive-floor variance double-counting in `common_rankdiff.py` (bit-identical on FB/RC/RS; fixed Instagram `+14.66%` excess to `1.000000`, bringing `P4` IG weekly `r1` down from `0.775` to `0.608`, matching `M0_R6` `0.618`).
  - **Direct `P4_m3_9sc` `Gate v1` & `≤3-year` tradeoff (§2z-eh):** Exact frozen `Gate v1` on `1c5ec8c`: FB **`0.088`** (`4/5`), IG **`0.299`** (`4/5`), RC **`0.153`** (`4/5`), RS **`0.199`** (`1/5`). Balanced analytical Atlas improves 3-yr curve stability and FB/RC Gate (`0.075 / 0.132`) but degrades IG/RS Gate (`0.359 / 0.216`) and `seven_closed` drops IG returning exits to `0.0%`; defaults stay bit-identical while `balance_bottom=True` is exposed opt-in in `_closed_form_atlas_drift` / `estimate_common`. Core framed as **7 dynamical scalars on fully observed platforms, expanding to 9 (`+ a_abs, b_abs`) when absence/censoring is material**, strictly targeting `≤ 3-year` horizons.
  - **Reconciliations & manuscript sync (§2z-eh):** Stationary fixed-pace worlds are time-reversible (`A = -0.18 pp [-0.99, +0.97]` vs. Reddit `+4.85 / +3.32 pp`); gradual 13w `3×` builds retain `69.3% / 78.7%` after 26w vs. `49.5% / 70.6%` (1w held 4w) and `36%–42%` (1w spikes). Updated `SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md` (+ 22 pp PDF), `paper/keynumbers_9sc.tex`, and `paper/pnas_template_9sc.tex`.

**Round-2 referees and the averaging null (§2z-df, 2026-10-18).** Three
models re-reviewed frame c; all say it is closer, and an editor would send it
out. Twenty claims were checked (`runs/2026-10-18_external_critiques_round2/SYNTHESIS_R2.md`).
- **Momentum survives the averaging null.** Block averaging alone gives
  adjacent-block changes about +0.24 (Working 1960). With disjoint supports
  and a half-year gap, momentum is still +0.14 on both Reddit ladders,
  against −0.005 for a world without persistence; Facebook shows none. Claims
  now use the gapped statistic, +0.14 to +0.20.
- **The submissions exponent is fragile:** 0.00–0.19 when one stratum is left
  out. Comments and Facebook are robust.
- **The moving-home model is a candidate.** Its gate win is on a 30-week
  panel, where it nearly is A (paired 5/5 against A in the same harness);
  its new part is tested only in sample. G2 passes as registered: in the
  same harness it beats A's dynamics on comments 4/5 (0.152 against 0.163)
  and fits the median 13-week move, but its 90th percentile is too thin.
- **Errors corrected:** the share label (geometric index), the head share
  wrongly blamed on momentum, the short-lag claim, the parameter count.
- **Gomez's later version (Appendix F)** already applies the decomposition
  across income percentiles. What remains ours is the rank-by-rank test with
  bands, the cohort estimator, the application and the dynamics.
- **Next with data on hand (reviewer consensus):**
  1. the momentum decomposition;
  2. long-panel gates with ablations;
  3. the harness repair and an out-of-period structure test;
  4. headline robustness;
  5. the Gomez decomposition of the arithmetic fall.

**The moving-home model (§2z-dd, 2026-10-18; development data; nothing
adopted).** A new opt-in module, `rankdiff_rdm.py`. A's personal home
becomes a lasting level that random-walks and holds the ladder by drift by
rank. The frozen code is untouched.
- **What A's home actually is.** On Facebook its σ_perm² is 0.02–0.12 a week
  with κ 0.1–0.2, so A's "home" is a medium swing.
- **Gate v1, both clean Reddit gates pass non-inferiority:** submissions
  0.097 (A 0.129, persistence 0.168); comments 0.152 (A 0.137). Facebook
  gives 0.123, but it was contaminated by development.
- **Reversion.** The model removes A's false reversion, reproducing the
  no-return slope on Facebook.
- **Recovery** passes on panels of 160 weeks or more. [§2z-df: six
  replications at 160 weeks; the hold closure untested.]
- **What it misses on Reddit:** its turnover, concentration and kurtosis
  targets. [§2z-df: the attribution to momentum is withdrawn; velocity raised
  the head index.] The root is broad MOMENTUM (Spearman +0.32 to +0.37 between
  consecutive annual changes; none on Facebook), which no tested model
  makes. Drift by name calibrated on submissions reaches +0.18 and FAILS
  transport to comments.
- **Verdict:** a movement-stack candidate, not the structure model. The
  owner decides whether it goes forward.

**The altitude prompt (§2z-dc, 2026-10-18).** A self-written prompt (owner's
request) chose a new headline: *size does not protect the leaders of online
attention*.
- Raw size–variance exponent 0.01–0.08 on three ladders, against 0.15–0.2 for
  firms.
- Engagement per item barely steadies with item count (γ 0.04–0.12 against
  0.5), so attention to a community moves as a unit.
- Displacement predicted ahead of time holds on comments (0.944) and fails on
  submissions (0.617).
- Calibrated jumps to random ranks are excluded; fixed-ladder rank diffusion
  is not.
- "Leaders lose ground" was killed by its method check.
- New frame beside the 10-18 one: `PAPER_FRAME_DRAFT_2026-10-18b.md`.

**Owner decisions and Gomez (§2z-db, 2026-10-18).**
- One paper with B as the spine; the old title is retired.
- Gomez (2023) already predicts displacement from measured volatility and
  tail index, and tests it on the Forbes 400. Our novelty is the whole-ladder
  test under heavy passing movement, with rank exchange excluded.
- The outline is now `paper/pnas_outline_v2.tex`.
- Bridge protocol v3 (draft) sets a margin by power: [0.85, 1.18] excludes the
  volatility-sorting rival, which the old band admitted 25% of the time.

**The count-identification proofs (§2z-bo).** Proof 7 was reviewed: no gap
found, no existing instrument supplies its experiment, and its certificate
is numerically vacuous. Proofs 4 to 6, 8 and 9 and a second audit of Proof 7
are uncommitted in Codex's debate working copy and are not in the record.
The typed-renewal result on `codex/typed-renewal-proof` is unreviewed.

## Evidence to date

| what | result | record |
|---|---|---|
| Frozen stacks: cards and gates on four panels | cards 8–14 of 15; gates at par or modestly better than historical mobility | §2z-g; `frozen-specs.md` in the stochastic-modeling skill |
| Registered confirmation, comments extension, frozen parameters | MIXED EVIDENCE: movement gate passed (0.032 vs 0.171, one 34-week block); parameter transport failed on s and κ; head-law trigger fired | §2z-q, §2z-r |
| Outcome-unseen backtest, long submissions panel | eight registered items passed; s-trend (P4a) and functional VR share (P9b) failed; departure deficit replicated | §2z-ae |
| Instagram 2023 dailies (P10, P11) | NOT ADJUDICATED: wrong observational unit in the registered build | §2z-ae |
| Binding claim paragraph for the paper | adopted by the owner | §6 addendum 2026-07-12 |
| Step-by-step ladder from a simple rank diffusion to the frozen stacks, five development panels (exploratory) | noise, home and short-lived swings carry 86% of the combined improvement on an equal-weight index of in-sample macro stability and the held-out gate; the amplitude step raises the macro index on all five panels; the reference gates of §2z-g were recorded at 3 reps and score 0.02–0.06 lower at 20 | §2z-ap; `runs/2026-10-12_ladder/` |

## Open residuals (measured)

1. **Established-departure deficit.** For the cohort with train-window
   permanent rank ≤ K/2, weekly exits from the top-K are under-produced
   2.3× on comments and 2.74× on submissions (3.3–3.4× for ≤ K/4). Empirical
   events are about 98.6% crossings by still-observed entities; simulated
   ones are 14–52% permanent deaths (§2z-ac, §2z-ae P7, §2z-ai). Measured
   2026-10-12 (§2z-au): 64–69% of the data's events are exits by endpoints
   already sitting near the boundary, four in five are repeat exits, and
   sudden lasting exits are 1.2–1.4% of events and over-produced by the
   simulation. On comments the deficit is as large inside the training
   window. Counted by endpoint (§2z-aw): 2.5–3.8 times as many relocate
   to the boundary zone as simulated, steps that stick are rare (5% of
   first exits against 17–30% simulated), and year over year the data's
   level moves like a random walk where the simulation's reverts.
2. **Head share.** S(1) over-produced on FB Era A (about 2.7×), on the
   comments extension, and on the Instagram rescue; under-produced on long
   submissions. The sign difference shows heterogeneity and does not isolate
   a cause (§2z-b, §2z-d, §2z-q, §2z-ae P8, §2z-af). Attributed on
   2026-10-12 (§2z-av): on comments and long submissions it is the
   first-week seeding of the unconditional simulation, sign included
   (seeding from endpoint means gives 1.00 and 0.97 of the data); on FB and
   Instagram it is rare spike weeks from the passing shocks, with the
   data's own far tails heavier than the simulation's in standardized
   units and bounded in raw size.
3. **Parameters are not stationary.** s drifts by era and differs by metric;
   κ levels moved 4–8× into the extension, with identification at that
   panel length in question (§2z-q, §2z-s, §2z-ae, §2z-ai).
4. **No endpoint-level predictive score exists.** The gate and
   `--dist-scores` both score pooled displacement distributions; frozen
   parameters under-disperse upper movement tails (§2z-q, §2z-ai). An
   endpoint's own changes are fat-tailed at every horizon from 1 to 52
   weeks and the simulation's are near Gaussian; the simulation's variance
   is 10–21% short at 78 weeks (§2z-au).
5. **VR13** slightly too persistent in simulation; partly a property of the
   scored functional (§2v, §2y, §2z-ae P9).
6. **Reversion-rate heterogeneity** κ_i is real (log-SD about 0.30) and did
   not predict out of sample (§2z-q E4, §2z-s).
7. **Parsimony is unmeasured.** About 500 moment-estimated band values over
   about 55 knots have never been tested against a low-dimensional form
   (§1, §2z-ai). A first measurement on the component side exists:
   the forward ladder of §2z-ap. It does not test the band profiles, and it
   has no leave-one-out. The band profiles were measured on 2026-10-12
   (§2z-at, with its half-sample numbers corrected in §2z-bk): the
   volatility profiles reproduce (0.71–0.97; σ_trans on FB 0.59); a
   straight line in rank reaches 76–97% of the reproducible share for six
   of nine and fails for the lasting volatility on FB and comments; the κ
   profile does not reproduce on FB or long submissions, does on comments
   (0.64), and sits on its slowest grid value at 31–52% of knots, so part
   of the κ shift in residual 3 is a boundary estimate.
   Recovery on simulated data (§2z-bc): fitted reversion has a median
   relative error of 0.9–1.7 and sits at a bound in 46–68% of bands; the
   tail-thickness moment is not self-consistent; the amplitude spread is
   recovered at its frozen value and reads 0.14–0.19 when the truth is 0.
8. **Breadth.** Two platforms and three metrics, plus a censored Instagram
   demonstration.
9. **An endpoint's volatility changes over time.** The half-to-half
   ratio is 0.80–0.85 in the data; only planted time-varying volatility
   lowers it (§2z-aw, §2z-bd). Forcing one amplitude on the lasting and
   passing parts inflates the FB head (§2z-as). The earlier reading that
   long-run and short-run volatility are different amplitudes is not
   established: that statistic detects the annual cycle (§2z-bd).
10. **An annual cycle on Reddit** that the model does not have and that the
    long-difference moments straddle (§2z-aw).

## Refuted or withdrawn — not to be re-proposed without new evidence

| idea | status | record |
|---|---|---|
| Finer rank bands as the explanation of within-band volatility dispersion (a 200× refinement explains 1–2% more) | refuted | §2c |
| A common time-varying volatility factor | rejected by measurement | §2d |
| `--md-vr` on short rolling train windows | regresses the gate; long panels only | §2i |
| Lifecycle drift as a constant trend | dead | §2p (H2) |
| "Lifecycle arcs" as more than "excess low-frequency structure" | language not supported | §2v |
| Missingness or population-matched scoring as the comments VR explanation | refuted | §2w |
| Burst or near-tie machinery for head churn | within Monte Carlo noise given the real state | §2o, §2t |
| Per-post Instagram variant | fails by the φ → 0 degeneracy | §2z-c |
| Within-entity level-variance stationarity anchor (`--eul-level`) | refuted by its own adoption gates | §2z-t |
| Rank-dependent t df; skewed fast innovations | refuted by head kurtosis and skew | §2z-v |
| Thinner fast-innovation tails | refuted: empirical standardized tails are fatter in every powered stratum | §2z-x, §2z-y |
| κ_i as a predictive lever | not predictive on the extension | §2z-q, §2z-s |
| In-panel parameter-vintage policy as the tail fix | harmless, and unable to power the test | §2z-v |
| "Core entities exit too often" | reversed under a permanent-rank cohort | §2z-z |
| "Exit machinery is exonerated" | withdrawn | §2z-ab |
| "The partition-anchor family is dead" | withdrawn; only the time-variance anchor is refuted, the cross-sectional or head-ladder reading is open | §2z-w |

## Not yet examined

By keyword search of MODEL_STATUS on 2026-10-08 (verify before relying on
it): cross-sectional dependence beyond the single common factor; whether large
drops sit in item supply or in per-item engagement on FB and Reddit (the
count columns exist); recovery of the full pipeline on its own simulated
data (Codex task V2); a moment-sensitivity exhibit; the gate's ability to
reject a wrong model. Dispersion to 78 weeks and return times of departures
were measured in §2z-au. An endpoint-specific annual cycle on the Reddit
panels and volatility that changes over time within endpoints were found
in §2z-aw; how much of the fitted reversion is the cycle is not measured.

## Data

`EXPOSURE_LEDGER.md` is authoritative. In short: all FB, Reddit 2018-12 to
2022-12, the short Reddit 2024-07 to 2025-01 panel and the Instagram 2023
panels are DEVELOPMENT. The Reddit bridge (2023-01 to 2024-06) is SEALED
and its acquisition is STOPPED by decision at 365.6 of 790.6 GB (35 of the
36 archives); a replacement drive is ordered and the WD was ejected at the
owner's instruction, to stay unplugged until it arrives (2026-10-11), so a
missing WD mount is intended. The WD write
failures of October 11 were one bad disk region under
`RC_2023-05.zst`, which fails reads as well as writes (§2z-ao); a restart
at 23:17 that day without that archive ran cleanly for 11 minutes and was
then stopped so the drive is not loaded while it holds CrowdTangle material
with no second copy: 1,817 GB of image archives. The 353 GB of daily TSVs
there are, by the owner's decision, the parquets in another format and are
not backed up. Resume only
with `tmp/reddit_bridge/resume_skip_RC_2023-05.zsh`: the earlier launch
scripts select all 36 files and fail on the same piece. Do not delete or
read through `RC_2023-05.zst` on the WD. A `shasum` of a file on that drive
is valid only if the kernel log shows no disk I/O error during the read.
Wikipedia 2025-01 is EXPOSURE UNKNOWN; nothing else
from Wikipedia is acquired.

By the owner's rule of 2026-10-11 (§2z-am), nothing in a sealed folder is
looked at until the owner says, in the conversation, that the named dataset
may be opened. The folders are listed in `SEALED_PATHS.json`;
`scripts/sealed_data_guard.py` checks every Claude Code tool call against
the list, and other agents are bound by the same rule in `AGENTS.md`.

As of 19:16 Japan time on 2026-10-11 the archive download was stopped,
after a disk write error at 18:01 (§2z-am, observation). Its current state
is in the newest data-operation entries of MODEL_STATUS.

## Decisions waiting on the owner

- **Decided by the owner on 2026-10-18 (§6 addendum, §2z-db):**
  - one paper with B as the spine;
  - the "Eulerian stability" title retired;
  - Gomez read: claim (a) withdrawn, remaining novelty in theory note §9;
  - the bridge protocol redesigned (`BRIDGE_PROTOCOL_V3_DRAFT_2026-10-18.md`).
- **From §2z-dd:**
  - whether the moving-home model goes forward as a movement-stack candidate
    (a re-freeze decision);
  - whether Reddit's momentum is pursued, starting with the raw-archive
    capture-delay audit (WD drive), which could show it to be partly an
    artefact.
- **Still open from these:**
  - approving the wording of the proposed B-spine binding paragraph (§2z-db
    §4);
  - choosing a title and between the two frames: 10-18 ("fast names, slow
    ladders") and 10-18b ("size does not protect", §2z-dc);
  - adopting protocol v3, then the first contact with the bridge;
  - the capture-delay and deletion audit (WD drive).

- **The draft protocol for forecasting the 2023 Reddit ladders** (§2z-cf;
  `BRIDGE_FORECAST_PROTOCOL_DRAFT_2026-10-14.md`): its forecasts are fixed;
  adopting it and building the 2023 panel would be first contact with the
  bridge. It is the concrete form of the next item.
- **Whether the rate law of §2z-cd becomes the sealed-data test**, and whether
  its implication for submissions after 2022 (the head goes on sinking if
  slides and variances persist) is registered before the 2023–2024 archive is
  opened. Both need a protocol committed first.
- **What follows V4** (§2z-by, 2026-10-14). Step 3 as written is closed. Two
  pieces of design work are open and neither is started: a second set of
  planted worlds with a growing population, a moving shape and a dated change
  at the top; and a revised slope prediction with a lasting variance free of
  averaging and passing swings, entry, and a shape allowed to move. Order and
  scope are the owner's call.
- Whether V4's two archives (37 MB) are published with `main`'s history at
  the next push, as V2's were (§2z-br).
- **D1, decided so far (§2z-ba):** the seeding change is approved (opt-in,
  structure simulation, time-median ladder; re-freeze still to be decided).
  Candidate 2 is withdrawn by a signed Claude–Codex consensus (§2z-be,
  `handoff/D1_debate/CONSENSUS.md`).
- **Whether the proof line continues.** Claude recommended on 2026-10-13
  (§2z-bp) to stop the count-identification proofs, keep the first proof
  result, and have the typed-renewal result read by a mathematician. The
  owner adopted the agenda and has not ruled on this.
- **The design of the sealed-data test of step 3**: measure movement on a
  new panel and predict its ladder with no constant taken from it. It has
  to be committed before any sealed folder is opened (agenda, step 3).
- **The rest of D1.** `D1_CANDIDATES_CLAUDE_2026-10-12.md` now carries
  Codex's review (§2z-bi) and a current decision list in its second status
  section: the re-freeze of the structure stacks with the seeding option;
  the comparison margin, as a working rule whose procedure has to be
  completed first; whether the 80-seed values become the recorded
  reference gates (three of the four old values were at 3 simulations,
  long submissions at 20); no change proposed to the wording around b = 1;
  whether the annual cycle and a limit on raw jump size wait.
- Whether the frozen gate's conditional simulator, which takes two weekly
  steps before its first recorded week, should be changed (§2z-bg).
- Whether endpoint-level proper scores and named baselines become a
  registered supplementary evaluation for the new datasets.
- Wikipedia protocol choices: entity key, primary window, universe rule and
  cap, which model generation the first block tests.
- The Reddit bridge protocol: source-transition and score-timing forensics
  before any karma panel.
- Moving off the WD when the replacement drive arrives (§2z-ao, addendum
  2): whether the 1,817 GB of CrowdTangle image archives are kept, and the
  copy order proposed there. The bridge download then resumes on the new
  drive, where `RC_2023-05.zst` is fetched fresh; the new location must be
  added to `SEALED_PATHS.json` before any bridge file is copied.
- A standing margin for judging a candidate change against the current
  model on the gate. The owner decided on 2026-10-11 to wait before setting
  a number (§2z-am). Until then the skill uses the registered convention
  (0.05, 20 reps) as a labelled stand-in. Measured on 2026-10-12 by Codex
  (§2z-ax): two 20-simulation evaluations of the same frozen stack differ
  by up to 0.018 (FB), 0.030 (comments), 0.022 (short submissions) and
  0.032 (long submissions) at the 95% level, and 0.013–0.025 at 40
  simulations; the error itself falls 0.008–0.022 from 3 to 20 simulations,
  mostly as the bias of an absolute error. Noise between a candidate and
  the incumbent on shared seeds is not yet measured: no candidate has been
  run.
- Whether to replace the kurtosis-based t-df moment.
- The b = 1 implementation gap between the main law and the frozen movement
  stacks (`frozen-specs.md` §5). §2z-ap adds measurements on both sides (the
  macro index rises at the movement-only amplitude step on five panels;
  `--mix-hetero` is the largest late gate step on comments); the direct test
  has not been run.
- Whether to re-record the four reference gates of §2z-g at 20 reps and
  2,000 bootstrap draws. They were recorded at the command-line defaults (3
  reps) and reproduce exactly at those; at 20 reps the same stacks score
  0.103, 0.137, 0.129 and 0.257 (§2z-ap).
- Whether a leave-one-out from each frozen stack is wanted beside the
  forward ladder of §2z-ap.
- A pandas-3 fix for the registered intake tooling (§2z-ai).
- The Instagram joint-post allocation build
  (`IG_JOINT_POST_ALLOCATION_PLAN_2026-07-18.md`).
- Whether to give Codex the same automatic check that Claude Code now has
  for sealed folders (§2z-am). Until then Codex is held by the written rule
  and the note files only.
- Whether the Wikipedia pilot and future loaders should themselves refuse
  to run on a sealed folder (`require_released`), which catches what a
  check of command text cannot (§2z-am).
- Enforcement and provenance tooling proposed in the skills review of
  2026-10-11 (§2z-ak) and not built: a machine-written run ledger; a
  manifest linking each published number to its run; hash-pinned evaluator
  files; a blind-verification harness; a backfill of `GATE_LEDGER.md`. The
  owner decided on 2026-10-11 that the skill scenarios need not be run
  under Codex.
