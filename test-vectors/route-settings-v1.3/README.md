# Routing Settings samples 1.3

These samples call the real frame handlers on a scratch store with synthetic
catalog, account, credential and usage data under a fixed clock. No provider or
daemon is contacted. The `anthropic` key in the account settings is an example;
it does not identify a real account or carry real provider data. All module and
consumer ids starting with `fixture-` are synthetic.

This directory extends `route-settings-v1.2`: the nine `effective-accounts-*`,
`what-if-*` and `role-describe-*.json` files are byte-identical copies of the
v1.2 files. The new `what-if-setting-overrides-decommissioned.json` recording
covers a settings wall that replaces a scorer reason: the metered route is
decommissioned, so the scorer rejects it as `decommissioned`, but the provider
`pin_only` rule also refuses it. The wire `reason` is that rule's prose, and
the entry carries the rule's `setting` pointer.

The account samples capture `role.describe`'s `result.account_policies` with the
input settings. The previews capture the `route.what_if` reply except
`snapshot_ms` and `elapsed_ms`, which measure the evaluation. The fixtures use a
weaker subscription model and a stronger metered model, with synthetic token
history for Mason's task pricing. `cost_usd: null` means there is no per-task
dollar estimate; `billing` identifies the billing class independently of cost.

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
| `role-describe-consumers.json` | `role.describe` lists the merged consumers with `priced_only` from user settings. |
| `what-if-setting-overrides-decommissioned.json` | Sidekick requests IQ 30 and EQ 40 with the metered route decommissioned. The scorer rejects it as `decommissioned`, but the provider `pin_only` rule also refuses it, so the wire `reason` is the rule's prose with `setting: /providers/fixture-metered/pin_only`. |

`SHA256SUMS` covers the JSON files in filename order. Verify with:

```sh
cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(settings_samples_tests::live_handlers_match_route_settings_v13_samples)'
```

Set `UPDATE_ROUTE_SETTINGS_V13_VECTORS=1` on that command to regenerate this
directory. The nine files copied from `route-settings-v1.2` are checked
against their v1.2 bytes through this test's samples; those files are never
updated here.
