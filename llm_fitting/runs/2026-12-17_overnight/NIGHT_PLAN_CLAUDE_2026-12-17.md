# Overnight plan, 2026-12-17 → 12-18 (Claude Opus 5.5)

Written at about 20:35 JST, before any new analysis ran. The owner asked for the
work that would most improve the paper's analytical core by 05:00, after
the Astra 6.3 and Fable 5.2 status reviews of today
(`runs/2026-11-25_common_model/status_review_2026-12-17/`).

## What the two reviews agree on, and what they leave open

Both reviewers would send the paper out. Both name the same two weak points,
and neither weak point can be fixed by rewording:

1. **Everything is in-sample to model selection.** Ten architecture rounds
   were chosen on the same four panels and the same five overlapping origins
   that later scored the rivals. The 3–4% margins over the augmented rivals
   (R1, R3, R4) are within plausible selection optimism (Fable). Prospective
   confirmation is "the principal opportunity to raise the paper's
   scientific ceiling" (Astra).
2. **Generality.** Three platforms, two platform families, one of them
   query-censored.

They also name sharper gaps that analysis can close:

3. Finding 1 rests on a pooled Var/IQR ratio, which "cannot separate rare
   jumps from persistent between-outlet differences in lasting volatility.
   I did not find that alternative tested" (Fable).
4. The 9-scalar model (`P4_m3_9sc`) and its analytical twin (`C2`) have
   never been run through Gate v1; the necessity of c_J, s_vol and absence
   was measured from the 12-scalar parent, not from P4; the size
   dependence of P4's lasting variance is misdescribed (jumps inherit b_T,
   so lasting variance falls toward the head); the Fig. 2C placebo is on a
   different statistic from the one plotted; the geometry counterfactual
   was run only on Submissions, the one panel without a head gradient.
5. The forecast wins are against weak baselines (no-change, rank-bin,
   EWMA). No flexible statistical forecaster has been compared.
6. The record stops at §2z-eb: Suite A (Round 10 parsimony) and Suite B
   (December rivals) are in no MODEL_STATUS entry and no ledger.

## Goals for tonight

### Goal 1 (flagship): a prospective, pre-registered test on a platform this program has never touched

**Attention to web outlets on Hacker News, 2019–2022, weekly, by domain.**
The ledgers have no Hacker News contact. It is a third platform family: web
outlets (single producers, like Facebook pages) whose items are surfaced by
a voting community (like Reddit). It is close to the owner's own subject,
the concentration of attention among web outlets, and its 208 weeks match
the Reddit panels' calendar. It is none of the datasets the owner reserved
for confirmation (Reddit 2023–24, YouTube, Wikipedia), which stay untouched;
Hacker News outside 2019–2022 is also left unread, so it remains available
for a later test.

Order, so that nothing about the outcome can shape the test:
1. Protocol committed first: frozen code by hash, every arm, every
   prediction with its pass rule, scope checks, what counts as a deviation.
2. Download to a blind folder by a committed script; no value inspected
   until the runner is committed and dry-run on development data.
3. One run. Every prediction scored, failures reported first.

The arms are the paper's: `P4_m3_9sc`, `C2_9sc_pure_param`, `M0_R6`, the
ablations `A2_svol0` and `A3_s2var`, the off-the-shelf rivals and the
augmented rivals from Suite B, the named baselines, and a flexible
machine-learning forecaster (Goal 3). This one run answers the selection
objection (rivals and model both meet unseen data), the generality
objection (a third family), and the weak-baseline objection.

### Goal 2: does Finding 1's "rare oversized moves" survive its rival explanation?

Separate rare lasting jumps from persistent between-outlet heterogeneity in
lasting volatility, with statistics that the two explanations predict
differently: tail weight of within-entity standardized lasting changes
(each outlet scaled by its own volatility from disjoint weeks), and how
concentrated in time an outlet's large moves are. Benchmarks from simulated
worlds through the same code: P4 (jumps), A3 (no jumps), and a
heterogeneity world with no jumps whose lasting-volatility spread is set to
match the pooled tail weight. Plus recovery of c_J from P4 worlds, and from
a heterogeneity world (where it should be found near zero).

### Goal 3: a strong flexible baseline

A gradient-boosted location–scale forecaster with an empirical residual
distribution (lags, EWMAs, rolling volatility, permanent rank, absence
history; hundreds of trees), scored on Suite A's exact origins, cohorts and
strata. It is the comparison a forecasting referee will ask for: can a
9-scalar generative model, fitted to moments and never to a score, match a
flexible forecaster trained on the loss? Its specification is frozen before
the Hacker News run and enters that protocol as a registered arm.

### Goal 4: close the record on the 9-scalar model

- Gate v1 (5 × 20, 2,000 bootstraps) for P4 and C2, paired with M0_R6, on
  all four development panels; logged.
- P4-based ablations (c_J off, s_vol off, absence off), Goals 1 and 2.
- Model-implied lasting variance by rank (diffusive core and jumps).
- The Poisson placebo for the statistics Fig. 2C actually plots.
- The geometry counterfactual on Facebook and Comments.
- Bit-identity of the uncommitted `jump_dist` edit on the default path.
- MODEL_STATUS entries for Suite A, Suite B and tonight; the ledgers;
  PROGRAM_STATE.

### Goal 5: synthesis for the owner

One report: what is now established, what failed, which claims change
evidence tier, the referee questions now answered, the numbers that need
correcting in the text, and proposed bounded claim language (proposals
only; the owner decides claim language).

## Rules kept

No sealed or EXPOSURE-UNKNOWN folder is opened (Reddit bridge, Wikipedia,
YouTube). No default, frozen stack, Gate v1 definition or registered
protocol is changed; new code lives in this run folder. Nothing is pushed.
Heavy jobs go through `scripts/heavy_lock.py`; swap is watched. Commits by
explicit path, after `scripts/health_check.sh`.

## Work split

| folder | who | goal |
|---|---|---|
| `hn_prospective/` | Claude (main session) | 1 |
| `mechanism_jumps/` | fork B | 2 |
| `ml_baseline/` | fork C | 3 (dev panels; code frozen into Goal 1) |
| `record_closure/` | fork A | 4 (runs) |
| record, ledgers, report | Claude (main session) | 4, 5 |

Forks do not edit MODEL_STATUS, the ledgers, PROGRAM_STATE, `paper/`,
`common_rankdiff.py` or tests, and do not commit.
