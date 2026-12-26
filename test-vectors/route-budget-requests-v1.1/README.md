# Route budget requests (`budget/v1`), set 1.1

These are the exact `budget/v1` owner bodies routing sends, captured through
the real admission, continuation and reassignment handlers with a fake
`budget/v1` owner. Each `*.request.json` is the frame body routing sent
(`{method, params}`); each `*.reply.json` is the stand-in owner's inner reply
(the `result` payload the owner returns; on the wire it travels as
`{"result": ...}`).

This set replaces [`route-budget-requests-v1`](../route-budget-requests-v1),
whose files stay as published. **Set 1 is out of date for a run that moves to
another key that is paid by use** (its `05` and `06`). Every other sample is the
same, byte for byte; `07` and `08` of set 1 are `12` and `13` here.

## What a move asks

The owner answers a request id that has an open or matched hold, or an open card,
with that hold or card, whatever login and amount the question names. So an
answer under the run's own id says nothing about the key that the run moves to.
Routing therefore asks about that key under another id, and only extends the hold:

1. **Routing knows the run's hold.** One question: it extends the hold
   (`hold_id`) with the new key, the step's cost and a request id of its own
   (`05`).
2. **Routing doesn't know a hold,** because it was restarted or an answer got
   lost. It first looks for the hold under the run's own id. That question has
   `est_cost_nanos` 0, `card` `never`, and no `credential_id`, `hold_id`,
   `max_cost_nanos`, `media` or `est_covers`.
   - The owner returns a hold: routing extends it as in 1 (`08` and `09`, `10` and
     `11`). The hold stays the run's when the new key is refused.
   - The owner allows without a hold: routing asks about the new key with the
     step's cost, under the run's own id (`06`, `07`).
   - The owner refuses, because a limit is reached or a card is open under that
     id: the move is refused, and routing asks nothing more.

Routing searches only while the owner lists `budget-run-estimate/v1`. An older owner
gets neither the search nor a question about the new key, and the move waits
until the owner is updated.

A question about the new key names the request's own card policy, if any. Routing
repeats the question of an open card unchanged. A card that was already open under
the run's id can be about another key, so its approval only finds the hold, which
routing then extends as in 1.

Both questions together wait at most 300 ms for the owner. Neither is asked
for a new admission, or for a renewal, which keeps its key.

The request id of an extension is `move-` and the hex SHA-256 of these parts, each
with its length in bytes before it as eight bytes, little-endian:
`striatum/budget-move/v1`, the caller's principal, the run's own request id,
`continuation` or `reassignment`, the `selection_id` of the continuation or the
`admission_id` of the reassignment, and the new key's `credential_id`. A repeat
of the same move onto the same key has the same id, also after a restart; a move
onto another key never has it.

## Samples

All ids are synthetic. The stamped `agent_id` (`fixture-head-agent`) and
`project_id` (`fixture-project`) come from the head scope the route was bound
under, not from the request body. `credential_id` names the paid login the
allocator chose: `credential-1` for the admissions `01`–`04`, the spare
`credential-2` for the moves. `est_cost_nanos` is `195072000` in every verdict
that names a login, from the budget estimate rules for
`example-subscription/model-c` with `initial_input_bytes` 4096: 1024
input tokens and the output reserve, both at the highest price that the catalog
has for the model, because it states none for them.

Replay the pairs in filename order. The first admissions of the runs in
`05`–`11` aren't part of the set. Before `05`, `08` and `10`, place the named
hold under the run's own id.

- `01-admission-allow`: admission `sample-admission-allow` is allowed; the
  owner mints `sample-hold-allow`.
- `02-admission-refuse`: admission `sample-admission-refuse` is refused; the
  limit is scope `overall`, period `day`.
- `03-admission-pending`: admission `sample-admission-pending` opens card
  `sample-card-pending`.
- `04-admission-pending-recheck`: the same admission id re-asks the card's
  exact question (byte-identical to `03`); the owner now allows with
  `sample-hold-pending`.
- `05-continuation-extend`: routing knows that run `sample-run-extend` holds
  `sample-hold-extend`. The new key is refused, so the run stays paused.
- `06-continuation-find-no-hold`, `07-continuation-fresh`: nothing is held for run
  `sample-run-fresh`. The question about the new key opens card
  `sample-card-fresh`.
- `08-continuation-find-hold`, `09-continuation-extend-found-hold`: the owner
  still has `sample-hold-found` for run `sample-run-restarted`. The new key is
  refused.
- `10-reassignment-find-hold`, `11-reassignment-extend`: the same for run
  `sample-run-reassigned`, which moves with `mode: "reassign"` under the
  admission id `sample-reassignment`.
- `12-release-moved-login`: while the owner answered, the chosen login was
  signed out and routing would now choose another one,
  so routing releases the first hold `sample-hold-moved` and does not admit.
  The owner replies `{"released":true}`.
- `13-withdraw-pending-admission`: releasing the paused admission
  `sample-admission-withdraw` withdraws its open card by verdict request id.
  The owner replies `{"withdrawn":true}`.

From this directory, verify the bodies with `sha256sum --check SHA256SUMS`.
