# Spending limits on decision-bound `route.account_for`

These are compact UTF-8 JSON frame bodies with synthetic IDs. Each case starts with a stored `route.select` decision for the same runner, provider and model. The successful admissions echo the request's `decision_id` in `reason.decision_id` and include the budget owner's hold.

The v1 caller-bearing replies showed an older shape; this release uses the contract's `AccountForAnswer` for those successes.

- `with-decision-allow`: the owner allows a pay-per-use API-key admission and the handler sends a response frame.
- `with-decision-pause-then-approve`: the handler sends an error frame for the `.pending` attempt; the identical `.approved` request receives a response frame after the owner allows it.
- `caller-bearing-with-decision-allow`: the same immediate allow with `params.caller`.
- `caller-bearing-with-decision-pause-then-approve`: the same pending error and approved retry with `params.caller`.

From this directory, verify the frame bodies with `sha256sum --check SHA256SUMS`.
