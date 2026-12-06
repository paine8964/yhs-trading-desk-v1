---
trigger: always_on
---
# Project Evolution & Learning Tracker Rules

1. **Never touch sidebar conversations**: Do NOT archive, rename, or delete the user's Antigravity sidebar conversations unless explicitly asked.
2. **Strict repo doc boundary**: Only store concise, code-adjacent engineering markdown (<60 lines/card) in `ROADMAP.md`, `docs/decisions/`, and `docs/knowledge/`. Never put PDFs, screenshots, or general research notes into this repo.
3. **Git Commit Trailers**: Whenever creating a git commit in this repo, append these trailers to the commit message footer:
   - `Agy-Conversation: <current ANTIGRAVITY_CONVERSATION_ID>`
   - `YHS-Module: <module-id from ROADMAP.md>`
   - `YHS-Intent: <one-line human-readable intent>`
4. **Non-linear distillation ("凝练入库")**: When the user asks to distill a conversation or finishes a module milestone:
   - Slice cross-module architectural principles into `docs/knowledge/*.md` (with `modules:` tags and `conversation://<id>` links).
   - Record major bugs/trade-offs into `docs/decisions/NNN-*.md` (with commit hashes and `conversation://<id>` links).
   - Update `ROADMAP.md` (`Build [x]` when verified; include a 30-second diagram/summary and 2 self-check questions, each paired with a project-grounded `- **参考答案**: ...` line; leave `Learn [ ]` for the user to check off).
   - Run `python tools/build_dev_map.py` to refresh `data_lake/dev_map.html`.
