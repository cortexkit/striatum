# AI Model Routing settings page samples 1.4

These samples extend [`route-settings-page-v1.3`](../route-settings-page-v1.3)
and the sets before it, whose files stay as published. `page.json` contains
requests and the corresponding replies from the real `route.settings_page` frame
handler. The clock, catalog and login identities are invented fixture data.

Nothing is new in the page's form. These are the pages of a new computer, where
nobody has written a setting yet. So `base` has no digest of a settings file, and
most lists are empty or short.

| File | Case | Scenario |
| --- | --- | --- |
| `page.json` | `no-model-list-yet` | No login, and Model Catalog hasn't delivered its first list. |
| `page.json` | `no-login` | The model list is there, but no login. |
| `page.json` | `one-paid-key` | The only login is a key with a price per use, so the question about it is open. |

Regenerate the samples and their checksums with:

```sh
UPDATE_ROUTE_SETTINGS_PAGE_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(settings_page_frames_match_the_desktop_samples)'
```

Run the same test without the variable to check the recording.
