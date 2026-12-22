# Consumer description samples

Routing advertises `consumer_descriptions` in `role.describe`. A module may
give each consumer (task) a one-line `description` of 1 to 120 Unicode scalar
values. Routing returns the text unchanged, whether or not the consumer also
declares a title. A child without its own description and a consumer listed
only in operator settings do not have a description.

Each JSON sample pairs a request with the real handler's response. `reply` is
the `{"result": …}` response body and `refusal` is the error body. The preview
samples omit the variable `snapshot_ms` and `elapsed_ms` timings. The ids are
synthetic, and no model or engine providers are needed: these previews record
the task's description independently of whether a route can be chosen. Files
are compact JSON with one trailing newline. `SHA256SUMS` lists every sample.

| File | Case |
| --- | --- |
| `role-describe.json` | The catalog and settings inputs, the full live capability list, and each described consumer. The parent has a title and description with surrounding spaces; one child has its own description without a title; the other child and the settings-only consumer have neither. |
| `what-if-parent.json`, `what-if-child.json` | Model previews of the parent and of its child without a description. |
| `media-preview-parent.json`, `media-preview-child.json` | The same cases for a transcription preview. |
| `refused-too-long.json`, `refused-two-lines.json` | Catalog declarations refused for invalid descriptions, health issues naming the rejected field, and previews refused because the consumers were not registered. |

The test `routing_v1::consumer_descriptions_tests::recorded_samples_match_the_handler`
fails when a sample no longer matches the handler. To re-record the samples,
set `UPDATE_ROUTE_CONSUMER_DESCRIPTIONS_VECTORS=1` to write to this directory,
or set the variable to a different directory:

```sh
UPDATE_ROUTE_CONSUMER_DESCRIPTIONS_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(=routing_v1::consumer_descriptions_tests::recorded_samples_match_the_handler)'
```
