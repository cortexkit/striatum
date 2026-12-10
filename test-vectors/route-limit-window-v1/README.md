# Usage limit names on routing/v1 refusals

These request/reply pairs are captured through routing's real frame handler
with synthetic accounts and a fixed clock. Requests contain `method` and
`params`; replies are Error frame bodies without a `result` or `error`
envelope. The JSON files preserve the bytes without a trailing newline.

The refused request is recorded, not the preceding runner observations and
other setup in the capture tests. `detail.limit_window` is for display only;
`detail.reset_at_ms`, when present, still governs waiting. An absent window
does not identify a usage limit.

- `pin-five-hour`: the runner reports exhaustion of a 5-hour window; the
  pinned route refuses with `quota_exhausted` and names `five_hour`.
- `accounts-blocked`: two accounts are held by different windows. The weekly
  window resets first, so the reply names `seven_day`.
- `weekly-reading`: a fresh Usage Limits reading shows a weekly window at 100%;
  the account quota hold refuses a new admission and names `seven_day`.
- `credit-exhausted`: a key's provider refused it for lack of credit. The
  account pool refusal names `credit`.
- `concurrency`: all admission slots are in use. The reply is `no_route`
  with reason `concurrency_full`, not a usage limit.

## Regeneration and verification

From the worktree root with writable sources:

```sh
UPDATE_ROUTE_LIMIT_WINDOW_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(=routing_v1::limit_window_tests::handler_samples_regenerate_byte_for_byte)'
```

Without the update variable, the test compares the exact handler bytes and the
manifest against their recorded contents. The deterministic clock is fixed at
epoch millisecond `1800000000000` at the start of each sample.

`SHA256SUMS` covers the JSON files and this README, excluding the manifest
itself. Verify it from the worktree root:

```sh
(cd test-vectors/route-limit-window-v1 && shasum -a 256 -c SHA256SUMS)
```
