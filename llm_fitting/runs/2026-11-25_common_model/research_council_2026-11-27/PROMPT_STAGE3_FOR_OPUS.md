# Research Council — Stage 3: Final Convergence, Decision Tree & Dissent Ledger (Member B)

You are **Council Member B** in the **final stage (Stage 3)** of our heterogeneous Research Council for the *PNAS*-track `rank-diffusion` program. After this stage, deliberation stops (preventing drift) and the Chairman will synthesize both final positions into an actionable Research Agenda & Experiment Plan for the project owner.

## Ground Rules (Strict)
1. **Read-only & strictly DEVELOPMENT data:** Do NOT edit files, do NOT open any SEALED or EXPOSURE-UNKNOWN datasets (`llm_fitting/SEALED_PATHS.json`).
2. **Read both Stage 2 anonymized cross-examination memos:**
   - Your Stage 2 memo: `llm_fitting/runs/2026-11-25_common_model/research_council_2026-11-27/ANON_STAGE2_B.md`
   - Peer A's Stage 2 memo: `llm_fitting/runs/2026-11-25_common_model/research_council_2026-11-27/ANON_STAGE2_A.md`
   - Notice in particular Peer A's analytical `m21 = -0.045` calculation, `1 - 2/π` covariance fix, `_model_increment_ratio` Laplace-vs-Gaussian bug catch, Most-Recent-Jump (`π_k = λ(1-λ)^{13-k}`) filter upgrade, and `D_N - 0.6D ≥ 0` + shuffle-screen hybrid.
3. **Anti-Sycophancy Rule:** Converge ONLY where the mathematics and evidence genuinely warrant agreement. Explicitly preserve any unresolved disagreement in Section 4 so the owner sees both sides clearly.

## Your Task (Write a Crisp, Decision-Ready Final Position to stdout in Markdown, ~1,000–1,500 words)

Structure into exactly four concise sections:

### Section 1: Final Consensus Diagnostic Battery (Cheap `<2-Minute` Screens First)
List the exact **3 to 5 fast falsifying screens** to run FIRST on DEVELOPMENT data (in priority order), giving for each:
- Screen name & exact hypothesis tested
- Exact mathematical/implementation guardrails (including bugs/traps caught in Stage 2, e.g., Laplace vs. Gaussian marks, `1-2/π`, `Var(Δ_h u)` flatness in `h`, moving forecast origin past any reversal used, etc.)
- Exact quantitative **Go / No-Go threshold**

### Section 2: Exact Conditional Decision Tree for Full Gate + Gold Evaluation & Stop-Rule
Given the strict development discipline against forking paths:
- Specify the **exact conditional decision tree** mapping the cheap screen outcomes to at most **one** (or clearly justified exception for estimator-fix + model) full Gate + Gold benchmark evaluation—and the exact condition that triggers **immediate freeze of Round 6 (`S2` primary, `S3` rival, `S2-var` ablation)** and transition to pre-registering the held-out datasets (`Reddit 2023–24`, `YouTube`, `Wikipedia`).
- State your final acceptance criteria for promoting any candidate over Round 6.

### Section 3: Direct Answer to the Owner on "+2–3 Theoretically Coherent Parameters"
In one crisp, candid paragraph, advise the owner on the big *PNAS* architectural question: **Which model architecture makes the strongest flagship paper—(a) Round 6 (`S2` + `S3` comparator) enriched with zero-scalar substantive diagnostics (`N/E` attribution + jump filter), (b) a unified single-arm `+2–3`-parameter Shock-Memory Law (`H1 SSML` + `P2`), or (c) an `S2/H1` core + `+3`-parameter volume observation equation—and which single cheap screen decides between them?**

### Section 4: Explicit Dissent Ledger (Unresolved Disagreements with Peer A)
Bullet each genuine disagreement that remains between you and Peer A (if any), stating your position, Peer A's position, and which empirical screen settles it.
