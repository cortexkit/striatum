# Project provider rules

These are synthetic request/reply pairs captured at the simulated Settings
service's `config.get` boundary and at Routing's real frame handler. They use
one scratch store, a fixed Unix time of `1800000000000` ms and deterministic
IDs. No live service or provider is called. Provider, project, credential and
runner data are invented.

The JSON files contain the captured frame bodies, serialized with stable key
ordering. `route_scope` describes the service-attested project on the route;
it is sample metadata, not a member of the request body. Responses appear
under `reply`, errors under `refusal`.

| File | Scenario |
| --- | --- |
| `config-omitted.json` | The effective view is the active global view with no project rule. |
| `config-empty.json` | The project's effective rule is an explicit empty array. |
| `config-allowlist.json` | The project's effective rule permits only `synthetic`. |
| `select-blocked.json` | The empty list blocks an automatic Mason selection. |
| `select-unusable.json` | An unusable list blocks selection with a separate typed cause. |
| `chair-pin-blocked.json` | The review chair cannot pin the denied keyless provider on the target project. |
| `select-waiting.json` | A first lookup miss leaves Mason waiting for project settings. |
| `panel-waiting.json` | That same miss leaves panel creation waiting before any seat is written. |
| `panel-zero-seats.json` | The empty list returns a normal panel answer with no seats and a shortfall. |
| `select-narrowed.json` | A worker selecting on the target project's attested route gets the allowed plan instead of its preferred keyless model. |

The recorder also checks unstamped and nondelegated selection, a stamped
control with no list, panel estimates, and actual account admission on the
synthetic plan without a spending hold.

From the repository root, verify the recorded bodies, directory inventory and
checksums with:

```sh
. scripts/test-env.sh
cargo nextest run --locked -p striatum-module --bin ck-striatum \
  -E 'test(project_provider_frames_match_the_desktop_samples)'
```

Set `UPDATE_ROUTE_PROJECT_PROVIDERS_VECTORS=1` on the nextest command to
regenerate the JSON files and `SHA256SUMS` in this directory only. When running
on a build server, return those files from the generation job. `SHA256SUMS`
covers the JSON files in filename order.
