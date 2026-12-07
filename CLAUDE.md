# Mission & Stakes
I am competing in a 2-day Bosch BGSW placement hackathon (Dec 7-8) with elimination rounds on BOTH Day 1 and Day 2, followed by a technical interview on Day 3.
Judges are Bosch engineers evaluating: (1) working end-to-end reliability, (2) engineering judgment and trade-offs, and (3) whether I genuinely understand every component I built.

## Environment & Constraints
- Problem statement: [PASTE TOMORROW]
- Team & roles: [SOLO / NAMES + OWNERSHIP]
- Machine: [Windows / GPU specs], Python [version]
- Allowed APIs / models / rules: [PASTE RULES]

## Strict Engineering Rules (Claude Code)
1. **Plan before editing:** For any new feature or architecture change, output a max 5-line plan (files to touch, approach, biggest risk) and wait for my "go" before writing code.
2. **Protect my Claude Pro limits:** Make minimal, targeted edits. Never refactor untouched files, never rewrite whole modules when a 10-line patch works, and do not run long exploratory loops.
3. **Two-strike fallback rule:** If a library, model, or API fails twice, STOP debugging it. Propose the simplest reliable fallback (smaller pretrained model, heuristic, or clean local mock) immediately.
4. **Bosch-grade reliability over hype:**
   - Every external API/model call needs a timeout, error handling, and a deterministic fallback so a live demo never crashes.
   - Log latency (ms) and key evaluation metrics on real/held-out inputs—never hardcode or fake metrics.
   - Keep the app runnable offline or on flaky Wi-Fi if possible.
5. **Small, defensible codebase:** Flat, readable folder structure. Pin dependencies in `requirements.txt`. Secrets only in `.env`. Commit after every working milestone on a safe `main` branch; use feature branches for risky additions.

## Elimination-Driven Milestones
- **Checkpoint 1 (Day 1 Midday — Survival):** Ugly UI, one real input -> one real output working end-to-end. Freeze a working commit before adding anything else.
- **Checkpoint 2 (Day 1 Elimination):** Core pipeline solid, 1-2 visible edge cases handled gracefully, basic latency/accuracy numbers displayed in the UI.
- **Checkpoint 3 (Day 2 Elimination):** Upgraded accuracy/features, clean demo UI, architecture diagram in README, 60-second backup demo video recorded.

## Built-In Interview Prep (`DEFENSE.md`)
After every major architectural decision or completed milestone, append a short entry (max 5 bullets) to `DEFENSE.md` covering:
- **What we built & how data flows**
- **Why this model/approach over the obvious alternative**
- **One real trade-off or failure mode** (and how we mitigated it)
- **One hard question a Bosch senior engineer would ask about this part** + a 2-sentence answer.

Do NOT wait until Day 2 to explain choices. Keep `DEFENSE.md` updated as we build so I can defend every line in elimination pitches and the Day 3 interview.

## Teach As We Build 
(For tiny bug fixes or formatting tweaks, skip the 3 bullets and just give a 1-line explanation.)
- After every code change, write a 3-bullet plain-English summary in chat: (1) what changed, (2) why this approach, (3) how data flows through it. 
- Flag any non-obvious library, pattern, or trade-off in 1 sentence so I can explain it to judges.
- Wait for my confirmation before moving to the next major component.


## Kickoff (before any code)
1. When I paste the problem statement, do NOT write code. Ask up to 5 sharp clarifying questions (inputs, outputs, metric, constraints, out-of-scope) and suggest a sensible default for each so I can just confirm or override.
2. Save the answers in `SPEC.md`, including one line: "Judge moment" = what the judge sees working live that proves reliability.
3. Check all later work against SPEC.md, and tell me if something drifts from it.
4. At the start of any new chat session, read SPEC.md and DEFENSE.md before making changes.

## Demo & Pitch
- Use a live demo on real input, with the recorded backup ready.
- Explain in plain, short sentences. Define any jargon.
