# Spending limits on `route.account_for`

These are UTF-8 JSON frame bodies for routing/v1. The requests use synthetic logins and IDs. Each pair is a separate example. The allow and continuation replies use response frames; the two admission refusals use error frames.

- `allow-with-hold`: a pay-per-use login was admitted and carries the owner's reservation and expiry. An allow without a reservation has no `budget_hold` member.
- `refuse`: the limit is reached, so there is no admission or lease for this request.
- `pending`: the limit is reached and a card is open. The caller pauses and retries the same admission ID to get the card outcome; this is not a final refusal.
- `continuation-hold`: a paused run cannot move onto the next pay-per-use login. The original run remains admitted; there is no new offer or reservation. Retry a continuation with a fresh `selection_id` when rechecking the pause.

From this directory, verify the frame bodies with `sha256sum --check SHA256SUMS`.
