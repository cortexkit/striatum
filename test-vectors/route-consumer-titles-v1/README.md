# Consumer title samples

Routing advertises the optional `consumer_titles` group in `role.describe`.
A module may then give any consumer (task) it declares, including a dotted
child, a short `title`: one line of 1 to 60 characters. Settings screens show
the title in place of the consumer id. A title belongs to the exact name that
declared it: a child without its own title has none, even when its parent has
one, and a name only the person's settings list has none.

Each JSON file pairs a request with what routing's real handler sent: `reply`
is the `{"result": …}` response body and `refusal` the error body with `code`,
`message` and `detail`. `route.what_if` replies leave out `elapsed_ms` and
`snapshot_ms`, which are timings that change on every call. Files are compact
JSON with one trailing newline. `SHA256SUMS` lists every sample.

All module and consumer ids are synthetic. The catalog has two modules:

- `fixture-alpha` declares `fixture-alpha.review` with the title
  `Code review`, its child `fixture-alpha.review.deep` with no title, and its
  child `fixture-alpha.review.quick` with its own title `Quick review`.
- `fixture-beta` declares `fixture-beta.job` with a title that spans two
  lines, which is invalid, so routing ignores that module's whole declaration.

Settings list one more consumer, `fixture-standalone`, that no module
declares.

| File | Case |
| --- | --- |
| `role-describe.json` | `role.describe` with its inputs (`catalog`, `settings`). Only `capabilities` and `consumers` of the reply are kept: `capabilities` includes `consumer_titles`; each consumer entry has `title` only when that consumer declared one. `fixture-beta.job` is absent. |
| `what-if-titled-parent.json` | Preview of `fixture-alpha.review`: the result has `title: "Code review"` beside `consumer`. |
| `what-if-untitled-child.json` | Preview of the declared child `fixture-alpha.review.deep`: no `title`, although its parent has one. |
| `what-if-titled-child.json` | Preview of the declared child `fixture-alpha.review.quick`: its own `title: "Quick review"`. |
| `what-if-undeclared-child.json` | Preview of `fixture-alpha.review.other`, a child no module declares: routing previews it under its parent's rules, with no `title`. |
| `what-if-settings-only.json` | Preview of `fixture-standalone`, listed only in settings: no `title`. |
| `refused-invalid-title.json` | The `fixture-beta` catalog entry with the two-line title, the issue routing reports for it (`consumer_declaration_issues`, from the `consumerDeclarations` member of routing's health report), and a preview of `fixture-beta.job` refused `invalid_request` because the consumer is not registered. |

The test `routing_v1::consumer_titles_tests::recorded_samples_match_the_handler`
fails when a recorded file no longer matches the handlers' bytes. To re-record
after an intended change, run it with `UPDATE_ROUTE_CONSUMER_TITLES_VECTORS=1`
(rewrites this directory) or set the variable to another directory:

```sh
UPDATE_ROUTE_CONSUMER_TITLES_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(=routing_v1::consumer_titles_tests::recorded_samples_match_the_handler)'
```

`role-describe.json` records the full `capabilities` list, so it must be
re-recorded whenever routing starts or stops advertising any group.
