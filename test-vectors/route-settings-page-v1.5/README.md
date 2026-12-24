# AI Model Routing settings page samples 1.5

These samples extend [`route-settings-page-v1.4`](../route-settings-page-v1.4)
and the sets before it, whose files stay as published. `page.json` and
`simulate.json` contain requests and the corresponding replies from the real
`route.settings_page` and `route.settings_simulate` frame handlers. The clock,
catalog and login identities are invented fixture data.

No member is new. The tasks that small decision models answer
(`broca.classifier` and the ones below it) now have values where they had null
or an empty list: `jobs`, `mix`, `refused`, `demand` and `ranges`. They can be
simulated, too. Every model in these places is a decision model.

Routing uses a paid decision model for these tasks without anybody's yes, so its
cell says `automatic` for them and `named` for every other task.

| File | Case | Scenario |
| --- | --- | --- |
| `page.json` | `classification-jobs` | `broca.classifier.mail` has jobs of three difficulties, and each goes to another model. `broca.classifier` has none. `reach` stays null in the cells of both tasks. |
| `simulate.json` | `classification-job` | A job of middle difficulty. `reach` comes from the models' grades for decisions, and EQ never matters. |
| `simulate.json` | `classification-without-one-plan` | An easy job when the plan of the cheapest model has no quota left. |

Regenerate the samples and their checksums with:

```sh
UPDATE_ROUTE_SETTINGS_PAGE_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(settings_page_frames_match_the_desktop_samples)'
```

Run the same test without the variable to check the recording.
