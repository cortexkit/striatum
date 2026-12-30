# AI Model Routing settings page samples 1.7

This set extends [`route-settings-page-v1.6`](../route-settings-page-v1.6) and
the sets before it, whose files stay as published.

Only the description of `paid_keys` is new. It now says in plain words what the
two values do, without naming them. The values and the members are the same as in
set 1.6. Seven other descriptions in the settings schema changed in the same way:
a person reads them in the app, so they name no file and no internal option.

| File | Case | Scenario |
| --- | --- | --- |
| `config-schema.json` | `/properties/paid_keys` | The setting with its new description. |

Regenerate the sample and its checksum with:

```sh
UPDATE_ROUTE_SETTINGS_PAGE_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(settings_page_frames_match_the_desktop_samples)'
```

Run the same test without the variable to check the recording.
