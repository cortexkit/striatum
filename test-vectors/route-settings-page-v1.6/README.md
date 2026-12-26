# AI Model Routing settings page samples 1.6

These samples extend [`route-settings-page-v1.5`](../route-settings-page-v1.5)
and the sets before it, whose files stay as published. `page.json` and
`simulate.json` contain requests and the corresponding replies from the real
`route.settings_page` and `route.settings_simulate` frame handlers. The clock,
catalog and login identities are invented fixture data.

**Set 1.5 is out of date in one point.** The tasks that small decision models
answer (`broca.classifier` and the ones below it) follow the same rule as every
other task now: a model that is paid by use, or costs nothing, is used only after
the person has allowed it. Until then its cell says `named`, with the source
`built_in`, and a job is refused with `no_model_allowed`. The three
classification cases of set 1.5 are here again, on a computer whose person has
allowed the two providers for `broca.classifier`. No member is new. The page
still asks its question about a paid key (`paid_choice`) only because of other
tasks; a refused classification job names the key itself.

New in this version is the warning `keep_free_left_out` in `changes.warnings`,
with the members `plan` and `reason`. The person asked quick setup to keep a
share of every plan free, and this plan stays at 0. The only `reason` so far is
`no_quota_reading`: Usage Limits never read the plan's quota. Nobody can tell
then whether the share is still there, so a plan with a share kept free would do
no background work at all. Show a sentence of your own for a `reason` that you
don't know.

- The warning comes only with the reply to the `quick_setup` change that asked
  for the share. No edit says that a plan was left out.
- When every plan is left out, the reply has `changes` with this warning although
  its `edits` are empty. Without the warning, a page with empty `edits` still has
  no `changes`.
- `quick_setup.keep_free.value` is the share that the other plans have.

The level `best` now removes the person's own `quality_at_100`, so the scale
follows the strongest model, also one that arrives later. It writes a number only
where a lower one is set for all computers. `balanced` and `save_quota` still
write the number of that day, and it stays when a stronger model arrives.

A task's `speed` has the new member `exceptions` when a plan, or a model of it,
runs at another speed than `value` for this task: a speed set for a plan or a
model holds where the task has none of its own, and a task can have one for a
single plan or model. Each entry has `target` (`{"plan": id}` or `{"model": id}`)
and `value`. A model is listed only when it differs from its plan. Without
exceptions the member is missing.

`paid_keys` in `config-schema.json` has a longer description than in set 1.2:
with `after_plans`, a plan that pauses for a moment is waited for, and a plan's
larger model comes before a pay-per-use key. Values and members are the same.

| File | Case | Scenario |
| --- | --- | --- |
| `config-schema.json` | `/properties/paid_keys` | The setting with its new description. |
| `page.json` | `classification-jobs` | `broca.classifier.mail` has jobs of three difficulties, and each goes to another model. `broca.classifier` has none. `reach` stays null in the cells of both tasks. |
| `simulate.json` | `classification-job` | A job of middle difficulty. `reach` comes from the models' grades for decisions, and EQ never matters. |
| `simulate.json` | `classification-without-one-plan` | An easy job when the plan of the cheapest model has no quota left. |
| `page.json` | `speed-of-a-plan` | No task has a speed, and the only plan is set to `fast`. |
| `page.json` | `keep-free-without-reading` | The computer's only plan has no quota reading, and quick setup should keep 20 percent free. |

Regenerate the samples and their checksums with:

```sh
UPDATE_ROUTE_SETTINGS_PAGE_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(settings_page_frames_match_the_desktop_samples)'
```

Run the same test without the variable to check the recording.
