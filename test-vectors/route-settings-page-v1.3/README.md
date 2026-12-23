# AI Model Routing settings page samples 1.3

These samples extend [`route-settings-page-v1`](../route-settings-page-v1) and
[`route-settings-page-v1.2`](../route-settings-page-v1.2), whose files stay as
published. `page.json` contains a request and the corresponding reply from the
real `route.settings_page` frame handler. The clock, catalog, quota and login
identities are invented fixture data.

New in this version: `plans[].accounts[].reason`, which says why an account is
`unavailable`.

| `state` | Meaning |
| --- | --- |
| `ready` | The account can take work now. |
| `out_of_quota` | It is at a limit of the provider. `resets_at_ms` says when it comes back, where routing knows it. |
| `unavailable` | It can't take work for another reason: `no_credit` (its paid balance is empty), `refused` (the provider refuses the login) or `paused` (requests failed several times, and routing tries again soon). Without `reason`, routing doesn't know why. |
| any other word | The vault's own mark on the login, for example `needs_reauth`. New words may come. |

An app treats a `reason` that it doesn't know as none.

| File | Case | Scenario |
| --- | --- | --- |
| `page.json` | `account-in-each-state` | A plan with six logins, one in each state and with each reason. |

Regenerate the samples and their checksums with:

```sh
UPDATE_ROUTE_SETTINGS_PAGE_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(settings_page_frames_match_the_desktop_samples)'
```

Run the same test without the variable to check the recording.
