# Personal model orders schema sample

`config-schema.json` records the `/properties/personal_models` field and its
referenced definitions from Routing's settings declaration. Keys are JSON
Pointers into the output of `ck-striatum --print-config-schema`.

This setting belongs to the user file on this computer. The project entries
are choices stored in that same file, not settings from a project or workspace
file. An empty order suppresses inheritance for that choice and can be set on
a project entry or a profile's specific nightly task. The earlier schema
samples in `route-settings-page-v1.2` and `route-settings-page-v1.6` are unchanged.

Verify this sample with:

```sh
cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(personal_models_schema_matches_its_published_shape)'
```
