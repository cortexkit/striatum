# AI Model Routing settings page samples 1.8

This set adds to [`route-settings-page-v1.7`](../route-settings-page-v1.7).
The earlier sets stay as published.

`config-schema.json` records `/properties/personal_models` and the definitions
it uses. The keys are JSON Pointers into `ck-striatum --print-config-schema`.
Personal model orders are saved on this computer. They can include choices
for a project, but the project's settings file cannot change them. An empty
project order or an empty order for a specific nightly task stops that task from
inheriting model choices.

Regenerate the sample and its checksum with:

```sh
. scripts/test-env.sh
UPDATE_ROUTE_SETTINGS_PAGE_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(personal_models_schema_matches_its_published_shape)'
```

Omit `UPDATE_ROUTE_SETTINGS_PAGE_VECTORS` to verify `config-schema.json` and
`SHA256SUMS` without rewriting them.
