# Caller-bearing `route.account_for` refusals

These are raw Subc error-frame bodies captured from Striatum's real route
handler with `params.caller` present. The tests use synthetic accounts, a fixed
clock and deterministic decision IDs. The bodies are not response envelopes and
do not include the frame headers.

| Sample | What the runner uses |
| --- | --- |
| `hold.json` | The absolute `until_ms` and the relative `retry_after_s` fallback. |
| `pool_exhausted.json` | The reported `limit_window` and quota recheck time. |
| `quota_unknown.json` | A transient refusal without an invented reset time. |
| `concurrency_full.json` | `no_route` with `reason: concurrency_full` and an absolute retry time. |
| `unservable.json` | A permanent refusal for disjoint candidate and eligible credentials. |
| `invalid_request.json` | A permanent refusal naming the invalid field. |
| `unknown_decision.json` | A permanent refusal without lookup details. |
| `admission_conflict.json` | A permanent refusal carrying the original decision ID. |

To regenerate the captures, run from the worktree root on the build server:

```sh
UPDATE_ROUTE_ACCOUNT_REFUSAL_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(/caller_bearing_refusals_tests::/)' &&
  (cd test-vectors/route-account-refusals-v1 && LC_ALL=C sha256sum README.md *.json > SHA256SUMS)
```

Run the same filter without the update variable to verify both the live response
bytes and the directory manifest.
