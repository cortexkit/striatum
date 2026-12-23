# AI Model Routing settings page samples 1.2

These samples extend [`route-settings-page-v1`](../route-settings-page-v1), whose
files stay as published. `page.json` and `simulate.json` contain requests and the
corresponding replies from the real `route.settings_page` and
`route.settings_simulate` frame handlers. The clock, catalog, task declarations,
quota and login identities are invented fixture data. `config-schema.json` holds
entries of the settings schema (`config.schema`) by their JSON Pointer.

New in this version:

- `paid_keys` on the page: when routing uses a key with a price per use by
  itself, `after_plans` (built in) or `by_price`. The click is
  `{"kind": "paid_keys", "value": "by_price"}`. A page without the member comes
  from an older version.
- A model that costs nothing is `named` for every task, with the source
  `built_in`, until a person sets it to `automatic`.
- `refused.resets_at_ms`, the Unix time in milliseconds at which the first model
  that could take the job has quota again. The member is present only when
  `refused.code` is `out_of_quota` and routing knows that time. Panels never have
  it.

| File | Case | Scenario |
| --- | --- | --- |
| `page.json` | `built-in` | A plan, a key with a price per use and a free model on a computer that states no setting. |
| `page.json` | `paid-keys-by-price` | The same page after the click on `by_price`. |
| `page.json` | `free-model-automatic` | The same page after one task may choose the free model. |
| `simulate.json` | `out-of-quota-until-reset` | The computer's only plan has used up its weekly window. The settings allow its model, so the reply names the missing quota and its reset, not the settings. |

Regenerate the samples and their checksums with:

```sh
UPDATE_ROUTE_SETTINGS_PAGE_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(settings_page_frames_match_the_desktop_samples)'
```

Run the same test without the variable to check the recording.
