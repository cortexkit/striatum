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
with that hold or card, whatever login, amount or scope the question names. So an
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
     step's cost, under the run's own id (`06`, `07`). Another decision may have
     placed a hold under that id since the search, so this question is strict
     (see below).
   - The owner refuses, because a limit is reached or a card is open under that
     id: the move is refused, and routing asks nothing more.

Routing searches only while the owner lists `budget-run-estimate/v1`. An older owner
gets neither the search nor a question about the new key, and the move waits
until the owner is updated.

## Strict placements

`strict_placement: true` has the owner compare a question with the earlier one
under the same id before it changes anything. Routing sends it only if the owner
lists `budget-strict-placement/v1` and the runner named
`account-final-on-resume/v1` in `consumer_capabilities` when it opened the route
that carries the request.

- With both, every question that places money without a `hold_id` has the member,
  priced or not: a new admission, and the question of a move after an empty search
  (`07`). The search, an extension and a renewal on the run's own key never have it.
- Without one of them, a new admission is asked about as before (`01` to `04`). A
  move whose search found no hold waits until both are updated, and so does an open
  card whose question was strict. That question is never repeated in a weaker form.

After `placement_mismatch` routing refuses for good with `account_unservable` and
`detail.reason: "spending_placement_changed"`. It neither releases the earlier hold
nor withdraws the earlier card.

## Other rules for a move

A question about the new key names the request's own card policy, if any. Routing
repeats the question of an open card unchanged. If an extension is approved but
the live move no longer matches, routing stops the attempt without using the
approval for the changed terms. A card that was already open under the run's id
can be about another key, so its approval only finds the hold, which routing then
extends as in 1.

Both questions together wait at most 300 ms for the owner. Neither is asked
for a new admission, or for a renewal, which keeps its key.

The request id of an extension is `move-` and the hex SHA-256 of these parts, in
order. Each part is preceded by its byte length as an eight-byte little-endian
integer. Strings are UTF-8 bytes.

1. `striatum/budget-move/v1`, the caller's principal, the run's own request id,
   `continuation` or `reassignment`, and the `selection_id` of the continuation
   or the `admission_id` of the reassignment.
2. The new key's `credential_id` and the `hold_id` being extended.
3. Optional `agent_id`, optional `project_id`, and optional step estimate in
   nanos. Each optional value starts with a one-byte part (`0x00` for absent,
   `0x01` for present). Only a present value has a second part: its string
   bytes, which may be empty, or its estimate as eight little-endian bytes.
   An unknown estimate stays absent in the id even if the request has to send
   the one-nano fallback.
4. The chosen speed tier (`standard` also represents an omitted tier), and a
   one-byte part for whether the move draws paid credits (`0x00` or `0x01`).

The extension always asks for a model step with no maximum. A repeat with the
same terms has the same id across a restart, independent of the routing decision
id and time. A move onto the same key with a different estimate, even a lower
one, asks a new question.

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
  `sample-run-fresh`. The owner and the runner's route both know strict
  placements, so the question about the new key is strict. It opens card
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
