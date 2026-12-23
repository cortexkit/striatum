# AI Model Routing settings page samples 1.1

These samples extend [`route-settings-page-v1`](../route-settings-page-v1), whose
files stay as published. `simulate.json` contains a request and the corresponding
reply from the real `route.settings_simulate` frame handler. The clock, catalog,
task declarations, quota and login identities are invented fixture data.

New in this version: `refused.resets_at_ms`, the Unix time in milliseconds at
which the first model that could take the job has quota again. The member is
present only when `refused.code` is `out_of_quota` and routing knows that time.
Panels never have it.

| Case | Scenario |
| --- | --- |
| `out-of-quota-until-reset` | The computer's only plan has used up its weekly window. The settings allow its model, so the reply names the missing quota and its reset, not the settings. |

Regenerate the samples and their checksums with:

```sh
UPDATE_ROUTE_SETTINGS_PAGE_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(settings_page_frames_match_the_desktop_samples)'
```

Run the same test without the variable to check the recording.
