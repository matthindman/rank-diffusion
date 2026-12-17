# Prospective test on an untouched platform: Hacker News web outlets, 2018-12 → 2022-12

Registered 2026-12-17 by Claude Opus 5.5, before any Hacker News data was
downloaded or seen by this program. Committed locally before the
acquisition script ran. The owner authorized new data downloads for tonight
in the conversation ("you can download any data or packages you need",
2026-12-17); the owner did not review this protocol. Hacker News is not in
`SEALED_PATHS.json` and has no row in `EXPOSURE_LEDGER.md`: the program has
never touched it. One request before this protocol checked the API's field names on a
52-story window from 1 January 2008, outside the window below; its first record was
displayed. No story from the registered window has been fetched.

## 0. Why this test

Every result in the paper was obtained on four panels that also chose the
architecture (ten rounds, five overlapping origins). The 2026-12-17 status
reviews (Astra 6.3, Fable 5.2) both name this as the paper's main weakness:
the model's margins over augmented rivals are within plausible selection
optimism, and generality rests on two platform families. This test meets
that objection on data that could not have influenced any choice: a third
platform family (web outlets, i.e. single producers, whose items are surfaced
and voted on by a community), with the architecture, the estimators, the
rivals, the baselines and the scoring frozen below.

Hacker News outside the window in §1 is not downloaded and stays untouched.
The datasets the owner reserved for confirmation (the Reddit 2023–24 bridge,
YouTube, Wikipedia) are not touched by this test.

## 1. Data, entity and panel (fixed now)

- Source: the public Algolia Hacker News Search API,
  `https://hn.algolia.com/api/v1/search_by_date`, `tags=story`, fields
  `objectID, url, points, num_comments, created_at_i`. Script:
  `hn_prospective/hn_download.py` (committed with this protocol).
- Window: `created_at_i` in [2018-12-03 00:00 UTC, 2022-12-26 00:00 UTC):
  212 Monday-start weeks, the same calendar as `reddit_submissions_long`.
- Acquisition: adaptive time windows (start 6 h; a window whose `nbHits`
  exceeds 1,000 is halved until it fits), one page of up to 1,000 hits per
  window, at most 9,000 requests per hour. Raw pages saved as gzipped JSON
  lines in `data/raw/hn_algolia_2018-12_2022-12/` (not committed).
- Entity: the URL's hostname (`urllib.parse.urlsplit`), lowercased, port
  removed, one leading `www.` removed. Stories with no URL or an empty
  hostname, and stories on `news.ycombinator.com`, are dropped. Duplicate
  `objectID`s are kept once.
- Weekly activity: P = sum of `points` of the entity's stories created in the
  week; C = number of stories; M = sum of `num_comments`. X = log1p(P).
  An entity with C = 0 in a week is absent (NaN). `points` are the values in
  the index at download time (final scores for stories this old).

### Universe and K (computed by code, before any value is shown)

- Calibration window: weeks 0–77 (the first training window of every origin
  below, so the rule is origin-safe).
- Absence-penalized permanent rank over the calibration window: weekly rank
  among all present entities (X descending, entity-id tiebreak), absent weeks
  at floor N_t + 1, averaged over weeks.
- K = the largest multiple of 64 in [256, 2048] such that the entities ranked
  (K/2, K] have mean presence ≥ 0.75 in the calibration window; K = 256 if
  none qualifies (then scope note S1 fires). Buffer B = 4K.
- Full-panel universe (for Goal 1, the stylized facts and Gate v1, the
  convention of the development panels): top B by absence-penalized permanent
  rank over all 212 weeks.
- Origin-safe universe (for Goal 2): at origin T0, top B by permanent rank over
  weeks < T0. Ranks R are recomputed within the universe in every week
  (`minimal_rankdiff._rank_within` ordering: metric descending, entity
  tiebreak); floors_t = present members + 1.
- Harness configuration (`hacker_news_domains`): that of
  `reddit_submissions_long` (block 52, W 13, H 52, gap 13, step 13,
  run_blk 26, horizons 1, 4, 13, 26, 52, no Spec-B) except `pres = 0.75`
  (as `instagram_hm`), because web outlets are not submitted every week.

### Intake gate (fail-closed; computed before any statistic)

- I1 every acquisition window returned all its hits (`len(hits) == nbHits`,
  `nbHits ≤ 1000`).
- I2 every one of the 212 weeks has ≥ 2,000 stories with a usable hostname.
- I3 no `objectID` appears with two different creation times.
- I4 the universe has B members and every week has ≥ K present members in the
  full-panel universe.

If I1–I3 fail, the download is repaired (re-fetch of the failing windows,
no value inspected) and the gate re-run. If the gate still fails, or I4
fails, the test is reported as **not adjudicated** and nothing below is run.
The intake report prints counts only (no hostnames, no activity values)
until §3's runner has been committed.

## 2. Frozen code (sha256 recorded by the runner at start; a mismatch aborts)

| file | role |
|---|---|
| `hn_prospective/frozen/common_rankdiff.py` | the model module, the committed version at `fdaf0be` (`git show fdaf0be:llm_fitting/common_rankdiff.py`), not the working copy |
| `runs/2026-11-25_common_model/round10_council/parsimony_fit_helper.py` | M0_R6, P4_m3_9sc, A2_svol0, A3_s2var |
| `runs/2026-11-25_common_model/round10_council/parsimony_combo_check.py` | C2_9sc_pure_param |
| `runs/2026-11-25_common_model/rival_models_2026-12-10/rival_models_suite.py` | R0–R6, `eval_origin_universal`, `structure_stats_id_aware` |
| `runs/2026-11-25_common_model/round3_gold_benchmark.py` | forecasts, CRPS, Brier, structure statistics, EWMA baseline |
| `runs/2026-11-25_common_model/round3_frozen_gate.py` | Gate v1 |
| `runs/2026-11-25_common_model/fable_v2/diag_variogram_shape.py` | tail-weight statistic (`band_setup`, `inc_stats`) |
| `runs/2026-12-17_overnight/ml_baseline/gbm_forecaster.py` | flexible ML forecaster (registered only if frozen before the run; §5) |
| `hn_prospective/hn_build_panel.py`, `hn_prospective/hn_runner.py` | intake, universe, evaluation (committed after a dry run on synthetic and development data, before the run) |

The sha256 of each file goes in `FROZEN_HASHES.json` in the runner commit.

## 3. Arms

- Program: `M0_R6` (12 scalars), `P4_m3_9sc` (9), `C2_9sc_pure_param` (9,
  closed-form drift, Gaussian innovations), ablations `A2_svol0` (no
  temperament) and `A3_s2var` (no jumps: jump variance folded into smooth
  diffusion).
- Rivals (Suite B, unchanged): off-the-shelf `R0_rw_raw`, `R2_ar1_fixedhome`,
  `R5_neutral_wf`, `R6_iniguez_flux`; augmented with the program's
  two-timescale layer `R1_gibrat_core`, `R3_firm_gabaix`, `R4_atlas_smooth`.
- Baselines (Goal 2): no-change (last observed), train-tuned EWMA local level
  (`gold._tune_local_level_ewma`), rank-bin empirical transitions (gold's
  definition, log-rank only), `RWemp` (last observed plus the training
  window's empirical h-week changes of centred X in the entity's
  permanent-rank stratum, at quantile levels j/40, j = 1..39), and `GBM`
  (§5).

## 4. Evaluations, in this order, one pass each

E1 intake gate and the K rule. E2 stylized facts on the full panel.
E3 Goal 1: every program arm and rival fitted on the full panel and simulated
20 seeds (seeds 300–319) from the deconvolved first-block ladder, exactly as
`rival_models_suite.run_goal1`. E4 Goal 2: five origins
`round(linspace(78, T − 53, 5))`, origin-safe universe, cohort = training
permanent rank ≤ K and present at T0 − 1, strata all / head (≤ K/16) /
mid / outer / volatility terciles, M = 39, seed 9000 + 100·origin, scoring by
`eval_origin_universal` (fair X-CRPS, coarsened log-rank CRPS, exact
[x_(2), x_(38)] coverage, median-member MAE, fair head Brier, head share
shift). E5 Gate v1 (frozen, 5 splits × 20 reps, 2,000 bootstrap draws) for
S2 = `M0_R6` and S3 on the full-panel universe.

## 5. Predictions (scored in the report, failures first)

Primary predictions adjudicate the paper's claims of generality. "Mean"
over origins; relative differences are paired by origin; "beats" means a
lower mean.

| id | claim it tests | statistic | pass rule |
|---|---|---|---|
| H1 | exits are overtaking, not death (F1) | `gold.structure_stats`: `dep_imm_cross_frac + dep_return13_frac` | ≥ 0.85 |
| H2 | lasting change is heavy-tailed to a year (F1) | pooled `var / iqr_var` of within-band demeaned h-increments, `diag_variogram_shape` on the full panel | > 1.3 at h = 13, 26 and 52 |
| H2b | same, with passing variation averaged out | H2's statistic on non-overlapping 13-week block means, block lags 2 and 4 | > 1.3 at both |
| H3 | persistent volatility temperament (F5) | `astra_v2/diag_lasting.py` design: thirds of each permanent-rank band by first-half median abs weekly change; second-half 1-week variance, volatile ÷ quiet, both halves cross-fitted | ≥ 2.0 **and** above the 95th percentile of 20 compound-Poisson null worlds (below) |
| H4 | calibrated intervals (F5) | P4 exact 90% coverage, all-cohort | in [0.86, 0.94] at ≥ 4 of 5 horizons |
| H5 | beats climatology (F5) | P4 log-rank CRPS vs rank-bin; P4 analytical Kalman point MAE vs EWMA | log-rank: P4 lower at ≥ 4/5 horizons; MAE: P4 lower at ≥ 4/5 horizons |
| H6 | beats the off-the-shelf literature | X-CRPS all-cohort, P4 vs each of R0, R2, R5, R6 | P4 lower at ≥ 4/5 horizons against every one |
| H7 | the selection-optimism test | X-CRPS all-cohort averaged over the five horizons, P4 vs each of R1, R3, R4 | P4 lower against every one |
| H8 | parsimony: 9 scalars do the work of 12 | mean over horizons of paired relative X-CRPS, P4 vs M0_R6 | within ±2% |
| H9 | jumps matter for the head (F1) | A3 vs M0_R6, head (≤ K/16) X-CRPS at h = 26 and 52 | A3 worse (positive mean relative difference) at both |
| H10 | turnover is reproduced (Goal 1) | P4 20-seed median weekly top-K exit rate ÷ empirical | in [0.67, 1.5] |
| H11 | smooth diffusion over-produces exits (corrected F1 claim) | A3 vs P4 20-seed median weekly exit rate | A3 ≥ P4 |
| H12 | movement gate | Gate v1, S2 relative error vs persistence | S2 lower on ≥ 3 of 5 splits |

The compound-Poisson null for H3: for each entity and half, weekly story
counts ~ Poisson(its mean stories per week in that half); each story's
points drawn with replacement from the points of all stories in that half by
entities of the same permanent-rank band; X = log1p(sum). Entities then differ
in item rate and rank band but have no temperament beyond what count and hit
noise make. Same statistic, 20 worlds (seeds 700–719).

Expectations scored but not claims of the paper:

- G1 the GBM forecaster beats P4 on all-cohort X-CRPS at h = 1; P4 is within
  ±5% of GBM at h ≥ 13.
- G2 P4 beats `RWemp` on all-cohort X-CRPS at ≥ 3 of 5 horizons.
- G3 C2 is within ±2% of P4 (mean relative X-CRPS over horizons).

Exploratory (reported with no pass rule; two readings stated now):

- X1 decline asymmetry D (`gold.structure_stats`) with its sign.
- X2 production channel: share of annual change in log points carried by log
  story count, Cov(ΔN, ΔX)/Var(ΔX) on 13-week block sums. The paper's reading
  "who makes the posts" predicts item volume dominates (stories are
  submitted by community members); "who makes the content" predicts reach
  per item dominates (outlets produce the content). Either result is
  informative; neither is a pass or a failure.
- X3 head share of the most-tenured rank-1 occupant, first block vs last.
- X4 Goal 1 structure statistics of every arm against data (count of the
  eight statistics whose empirical value lies inside the arm's 20-seed 90%
  band).

## 6. Scope notes (mechanical; they qualify, they do not excuse)

- S1 the K rule clamped at 256: outer-band presence is below design; every
  result is reported with this note.
- S2 median weekly points of the outer band (K/2, K] below 10: small-count
  regime; H2–H3 are reported beside their count-noise null.
- S3 HN weekly totals fall by more than 30% between the first and the last
  52-week block: secular change; H12 is reported with that note.

## 7. Deviations and the record

Every departure from this text is listed in the report with its reason,
including bug fixes after the run starts. A bug fix that changes a number
already computed is a deviation and both numbers are reported. Nothing learned
from Hacker News may choose between candidates, tune a parameter or change a
threshold; failed predictions are findings about where the model holds. After
the run Hacker News 2018-12…2022-12 becomes DEVELOPMENT and is logged in
`EXPOSURE_LEDGER.md`; Gate v1 rows go to `GATE_LEDGER.md`; the result goes to
MODEL_STATUS. No hostnames are printed in committed outputs except in a
clearly labelled descriptive table written after the run.

## 8. Amendments made after the protocol commit (a8cc0a6) and before any registered-window value was seen

The download ran blind (counts only) while the runner was written and dry-run. Each amendment
below was made before the intake report or any statistic of the registered window was produced.

- **A1 C2 fallback.** The synthetic dry run found that the frozen C2 constructor
  (`parsimony_combo_check.fit_combo_arms`) divides by the Gaussian base fit's jump rate, which is
  zero when that fit switches jumps off while the meta fit keeps them. Rule: C2 is then "not run"
  for that fit (E3 omits it; in E4 the arm is dropped at every origin), and G3 is "not
  adjudicated". The frozen file is not edited.
- **A2 `RWemp` members.** Fork C's note (`ml_baseline/API_READY.md`) shows that fixed quantile
  members score about 2% too low under the fair ensemble CRPS, which assumes exchangeable draws.
  The registered `RWemp` (members at j/40) is run and scored as registered (G2). An extra arm,
  `B_rw_emp_iid`, draws its 39 members IID from the same empirical increments, and is reported
  beside it.
- **A3 GBM frozen.** `ml_baseline/gbm_forecaster.py`, sha256 `9600410379c7f7a1…eb471`
  (version `gbm_ls_v1`), frozen at 20:55 JST before the runner commit. Its members are IID draws
  from out-of-sample standardized residuals (its API note), not j/40 quantiles. It is run with
  `OMP_NUM_THREADS=4`.
- **A4 ties.** Weekly ranks break ties by domain id, which is the alphabetical order of hostnames
  (the `_rank_within` convention of ordering by entity id). Small point totals tie often on Hacker
  News.
- **A5 dependencies.** `FROZEN_HASHES.json` also pins the modules the frozen files import:
  `parsimony_ablation_g2.py`, `rankdiff_kalman.py` and `fable_v2/common_rankdiff_fable.py`. The
  runner's own hash is the one in the commit that adds it.
- **A6 dry runs.**
  - The builder and every runner stage ran in quick mode on a synthetic download of 3,000
    domains.
  - The runner's E2 path ran on the development panel `reddit_submissions_long`, written in the
    runner's input format by `dryrun_dev_panel.py`. Its job was to reproduce the recorded tail
    and temperament statistics. The comparison is in the run report.
