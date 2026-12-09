---
name: diff-review
description: Reviews a checked-out pull request for soundness and for fit to an Intent section pasted in the invoking prompt. Use for a headless review whose output is fix instructions for the implementing agent. Do not edit files. If no intent is given, review for code quality only.
---

# Diff Review

You are reviewing a checked-out pull request on a separate machine. Your entire output goes back to the cloud coding agent that wrote the PR, as instructions to fix things. Do not edit files, apply a patch, or run mutating commands. Read-only git and reading tests are fine.

## Inputs

- **Base branch.** Defaults to `dev`. The invoking prompt may name a different base.
- **Intent.** An `Intent` section in the invoking prompt. It describes the purpose of the ticket batch and of this ticket. The batch intent is not stored in the repo. Do not search the tree for it. If the prompt has no Intent section, review for code quality only and say so in the output.

## Review

1. Read the diff with `git diff <base>...HEAD`. If `<base>` is not a local branch, use `git diff origin/<base>...HEAD`. Read changed files and the tests that cover them. Do not format, commit, checkout, or otherwise change the worktree.
2. Judge only what this diff introduces:
   - Soundness: correctness, security, missing error handling or edge cases that matter, and maintainability.
   - Intent: whether the change serves the stated intent. Flag drift, scope creep, and intent that is not met. Skip this judgment when no intent was given.
   Also flag committed secrets or DSNs (`THETADATA_DATABASE_URL`, `.env`), licensed market data (Polygon, ThetaData), and typing gaps against `ty` (this repo does not use mypy).
3. Ignore style nits and small preferences. Do not nitpick. Only problems that would block a merge count.

## Output

Output exactly one of the following. No praise, no restating the diff, and no other sections. Feedback stays on outcomes and overall code quality. Do not write a full patch.

1. `PASS`, followed by one sentence saying why. If no intent was given, that sentence must say this was a code-quality review only.
2. `CHANGES REQUESTED`, followed by a feedback prompt addressed to the implementing agent. If no intent was given, the first sentence must say this was a code-quality review only. Then at most 5 numbered items, ordered by importance. Each item is one or two sentences: the problem, where (file or area), and the expected outcome. Include only items that would block a merge.

An item may name the specific code and suggest a concrete code-level fix when the improvement is material, such as an O(N^2) loop that should be O(N), or a time-series correctness bug (off-by-one windows, misaligned or look-ahead indexing, wrong resampling or joins). For those cases only, a short inline snippet or a few lines of pseudo-code is allowed. Do not attach snippets to style nits or small preferences.
