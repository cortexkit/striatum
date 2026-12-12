# Routing Settings samples

These samples call the real routing frame handlers on a scratch store with
synthetic catalog, account, credential, and usage data. No provider or daemon
is contacted. The `anthropic` key is the settings example's provider name; it
does not identify a real account or carry any real provider data.

The account samples capture `role.describe`'s `result.account_policies` with
the input settings document alongside it. `role.describe` reports the merged
policy for each configured provider. `route.account_status` reports current
account availability and quota, not the configured strategy and order.

The preview samples use a weaker subscription model and a stronger metered
model, with synthetic token history for Mason's task pricing. IQ sets the task's
requested capability level on a scale from 0 to 100. Each contains the full
`route.what_if` reply except `snapshot_ms` and `elapsed_ms`, which measure the
evaluation rather than the routing result. The clock is fixed.
`cost_usd: null` means the reply has no per-task dollar estimate, not that the
task is free.

| File | Scenario |
| --- | --- |
| `effective-accounts-defaults.json` | No `accounts` group; both providers use sticky selection. |
| `effective-accounts-global-hybrid.json` | Both providers inherit the global hybrid strategy. |
| `effective-accounts-provider-ordered.json` | One provider sets its own ordered strategy and account order; the other inherits hybrid. |
| `what-if-sidekick-30.json` | Both models clear the bar; Sidekick selects the subscription model with `cost_usd: null`. |
| `what-if-mason-50.json` | The subscription model falls below the floor; Mason selects the metered model with a task cost estimate. |
| `what-if-mason-70.json` | A higher Mason demand sets a higher bar; the metered model still clears it. |

`SHA256SUMS` covers the JSON files in filename order. Verify with:

```sh
cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(settings_samples_tests::live_handlers_match_route_settings_samples)'
```

To regenerate these files, set `UPDATE_ROUTE_SETTINGS_VECTORS=1` on that
command. No existing sample sets are modified.
