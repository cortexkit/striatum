# Routing Settings samples 1.2

These samples call the real frame handlers on a scratch store with synthetic
catalog, account, credential and usage data under a fixed clock. No provider or
daemon is contacted. The `anthropic` key in the account settings is an example;
it does not identify a real account or carry real provider data. All module and
consumer ids starting with `fixture-` are synthetic.

This directory extends `route-settings-v1.1`: the eight `effective-accounts-*`
and `what-if-*` files are byte-identical copies of the v1.1 files. The new
`role-describe-*.json` recordings capture `role.describe`'s
`result.consumers` with their input beside the reply, as the account samples
do. The desktop task picker should read only `consumers`
(`[{id, priced_only}]`); the other `role.describe` members (`capabilities`,
`ops`, `kinds`, `runners`, `account_policies`, `requirement_fields`) are not
part of this contract.

The account samples capture `role.describe`'s `result.account_policies` with the
input settings. The previews capture the `route.what_if` reply except
`snapshot_ms` and `elapsed_ms`, which measure the evaluation. The fixtures use a
weaker subscription model and a stronger metered model, with synthetic token
history for Mason's task pricing. `cost_usd: null` means there is no per-task
dollar estimate; `billing` identifies the billing class independently of cost.

The consumer recording uses a synthetic daemon catalog of three entries and
user settings with two `/consumers` names:

- `fixture-alpha` declares `fixture-alpha.task` and its dotted child
  `fixture-alpha.task.subtask`.
- `fixture-beta` declares `fixture-beta.job`.
- `fixture-standalone` is named only in user settings `/consumers`, with no
  catalog declaration.
- `fixture-beta.job` sets `pay_per_token: true` in user settings, so its
  entry reports `priced_only: true`; every other entry reports
  `priced_only: false`.

Dropped and ignored cases:

- The `fixture-alpha` declaration of `other-namespace.task` is dropped: a
  consumer name must equal its module id or start with `<module>.`, so a name
  outside the declaring module's namespace is never listed.
- The `fixture-gamma` catalog entry is ignored entirely: it is not
  `nonce_verified` (the daemon's proof that it spawned the running process),
  so none of its declarations is trusted.

| File | Scenario |
| --- | --- |
| `effective-accounts-defaults.json` | No `accounts` group; both providers use sticky selection. |
| `effective-accounts-global-hybrid.json` | Both providers inherit the global hybrid strategy. |
| `effective-accounts-provider-ordered.json` | Anthropic sets its own ordered strategy and account order; the other provider inherits hybrid. |
| `what-if-sidekick-30.json` | Both models clear the bar; Sidekick selects the subscription model with `cost_usd: null`. |
| `what-if-mason-50.json` | The subscription model falls below the floor; Mason selects the metered model with a task cost estimate. |
| `what-if-mason-70.json` | A higher Mason demand sets a higher bar; the metered model still clears it. |
| `what-if-no-pick.json` | The preview's `not_for` overrides exclude both models for Mason at IQ 100; no route is adequate, `pick` is `null`, and the row returns a refusal. |
| `what-if-operator-exclusion.json` | Sidekick requests IQ 30 and EQ 40. The metered provider is pin-only; its exclusion names the provider setting and the subscription model is picked. |
| `role-describe-consumers.json` | `role.describe` lists the merged consumers above with `priced_only` from user settings. |

`SHA256SUMS` covers the JSON files in filename order. Verify with:

```sh
cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(settings_consumer_samples_tests::live_handlers_match_route_settings_consumer_samples)'
```

Set `UPDATE_ROUTE_SETTINGS_V12_VECTORS=1` on that command to regenerate this
directory. The eight files copied from `route-settings-v1.1` are checked
against their v1.1 bytes through this test's samples; those files are never
updated here.
