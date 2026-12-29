# Pool reset on `route.account_for`

These compact UTF-8 JSON frame bodies use synthetic accounts and a fixed clock.
They are intended for both Model Runner and Third-Party Harnesses.

- `quota-initial-*` and `reserve-initial-*` are Error frames with the snapshot in `detail.pool_reset`.
- `quota-hold-*` and `reserve-hold-*` are Response frames with the snapshot in `result.pool_reset`, beside `until_ms`. The reserve holds keep their original string detail.
- `caller-bearing-initial-dated` is a quota Error frame for a request with `params.caller`.
- `*-dated` includes a provider-stated reset and its window; `*-count-only` includes the account count but no proved reset. The display snapshot is independent of the retry schedule.
- The four `*-without-member` pairs are compatibility baselines from `96ea7c743`, when the handlers did not yet emit `pool_reset`. They are **not** current handler output. Each uses the same request and account state as its `*-dated` counterpart. The tests remove only `pool_reset` from the current reply before comparing it to the baseline.

Public-reader checks: separate runs with Model Runner 0.4.294 and Third-Party Harnesses 0.1.3 are pending. They check that the readers accept these captures and treat malformed snapshots as absent without changing the enclosing reply. Malformed examples are not part of this directory.

From this directory, verify the frame bodies with `sha256sum --check SHA256SUMS`.
