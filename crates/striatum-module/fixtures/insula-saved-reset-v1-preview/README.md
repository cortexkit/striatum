# Saved resets, samples (preview)

Written by hand from `saved-resets-contract.md` version 1 on 23 December 2026, not made by the module. All ids are invented. A set made by the real module replaces it, with a tag, when insula's part is on master.

- `question*.json`: what routing sends. `answer-*.json`: what it gets, one per outcome and reason.
- `usage-get-*.json`: only the envelope of `usage.get`; the readings are left out. Absent or unknown means `by_hand`.
- `event-body.json`: the body of `saved_reset_used`.
- Optional and left out in some samples: `kind`, `remaining`, `retry_after_ms`, `model_window_ids`.
