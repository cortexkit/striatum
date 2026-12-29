# Spending wait recordings

These are synthetic `route.account_for` exchanges captured from the routing
frame handler. Each case records the request, reply frame type and complete
reply body. Owner calls come from the fixture's budget endpoint, not from the
router's reply. The harness fixes its clock and generates deterministic IDs.

- `admit-fork-renew.golden.json` records requests with and without a `caller`
  member, including a repeat with a second wait delay, a paid grant and its
  replays.
- `recovery.golden.json` records both forms of reassignment and plain
  continuation after reopening SQLite. A wait on the lookup and a wait on
  the extension are separate cases. A lookup alone and a silent extension
  grant nothing; only a matching paid allow grants the move.

Regenerate only with `UPDATE_SPENDING_UNSETTLED_EXCHANGES=1` and a test filter
for `unsettled_replays_`. The normal test compares the recordings byte for
byte. These synthetic tests do not replace the client recordings documented
in [the routing replay README](../replay/README.md).
