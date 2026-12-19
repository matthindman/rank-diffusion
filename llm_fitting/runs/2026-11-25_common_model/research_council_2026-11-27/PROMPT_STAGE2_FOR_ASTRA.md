# Research Council — Stage 2: Anonymized Cross-Examination & Evolution (Member A)

You are **Council Member A** in Stage 2 of our structured, anti-sycophancy heterogeneous Research Council for the *PNAS*-track `rank-diffusion` program.

## Ground Rules (Strict)
1. **Read-only & strictly DEVELOPMENT data:** Do NOT edit files, do NOT run destructive commands, and do NOT open any SEALED or EXPOSURE-UNKNOWN datasets (`llm_fitting/SEALED_PATHS.json`).
2. **Read ONLY these files in `research_council_2026-11-27/`:**
   - Your own Stage 1 memo: `llm_fitting/runs/2026-11-25_common_model/research_council_2026-11-27/ANON_PEER_A.md`
   - Your peer's anonymized Stage 1 memo: `llm_fitting/runs/2026-11-25_common_model/research_council_2026-11-27/ANON_PEER_B.md`
   - You may also consult `llm_fitting/SYNTHESIS_ROUNDS_1_TO_9_2026-11-27.md`, `llm_fitting/SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md`, `llm_fitting/common_rankdiff.py`, and archived DEVELOPMENT JSONs to verify mathematical claims.
3. **Anti-Sycophancy & Truth-Seeking Rule:** Do NOT fold on strong ideas just to be polite or reach smooth consensus, and do NOT defend your own Stage 1 ideas out of ego. Judge every proposal (yours and Peer B's) strictly by **mathematical soundness, identifiability on our actual panel lengths (`T = 52–213`), PNAS scientific/theoretical coherence, and empirical falsifiability.** Mark any new calculations as **[own arithmetic]**.

## Your Task (Write Your Stage 2 Cross-Examination Memo to stdout in Markdown, ~1,800–2,600 words)

Structure your memo into exactly four sections:

### Section 1: Steelman & Rigorous Audit of Peer B's Memo
- **Best orthogonal contribution from Peer B:** What is the single sharpest idea, mathematical diagnosis, or empirical catch in Peer B's memo that your Stage 1 memo missed or under-valued?
- **Proposal-by-proposal stress test of Peer B (P1, P2, P3, P4):** For each of Peer B's four proposals, evaluate:
  - Mathematical validity & exact relationship to your own proposals (e.g., Peer B's **P1 SML** `α|J|` + `m21` derivation and `step_lasting` boundary-drift bug catch vs. your **Proposal C** sign-dependent shock timing; Peer B's **P2** joint surface estimator; Peer B's **P3** exact `N/E` mechanism split vs. your **Proposal A** volume-as-second-observation; Peer B's **P4** 13-week CP-RBF + SNR=1 critique vs. your **Proposal B** 1-step empirical-burst filter).
  - Concrete failure modes, hidden assumptions, Dead-End Registry risks, or *PNAS*-referee objections.
  - Verdict on each Peer B proposal: `ENDORSE / EVOLVE / DEMOTE / REJECT` with a 1-sentence justification.

### Section 2: Honest Self-Audit (Concessions vs. Defended Disagreements)
- **Concessions:** Where did reading Peer B genuinely expose a gap, over-optimism, or better alternative to your own Stage 1 proposals (`A–D`) or your stop-rule?
- **Defended Disagreements:** Where do you firmly disagree with Peer B's diagnosis, mechanisms, or stop-rule (e.g., whether `α|J|` can reach empirical `|m21|` vs. sign-dependent timing; whether 1-step empirical-burst likelihood beats Gaussian 13-week CP-RBF; whether your strict 1-full-evaluation budget beats Peer B's 2-round budget)? For each genuine disagreement, specify **what cheap empirical test** (not verbal debate!) should settle it.

### Section 3: Evolved Hybrids (Combining the Best of Both Memos)
- Propose **1 to 2 concrete Evolved Hybrids** that fuse complementary strengths from Peer A and Peer B into something stronger than either Stage 1 memo alone (giving exact math, scalar/conceptual accounting, and why the combination avoids added fragility).

### Section 4: Updated Combined Ranking (Across All Stage 1 Proposals + Evolved Hybrids)
A compact table ranking the **top 5–6 candidate workstreams** across BOTH memos and your hybrids, stating: Rank, Candidate Name (origin: A / B / Hybrid), Role in Paper (Core Model / Estimator / Filter / Substantive Test), Cheapest Kill-Test, and Go/No-Go Threshold.
