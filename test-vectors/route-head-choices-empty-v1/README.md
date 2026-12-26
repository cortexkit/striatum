# Why `route.head_choices` returns no models

`empty.json` contains four named request/reply pairs recorded from the routing
handler with an invented runner, catalog and logins. Each `reply` is the
Response body, including `result`.

- `list-pending`: routing has noticed a missing model list within the last
  three minutes. A fresh list from the runner can change the answer.
- `no-login-fits`: routing has a current list, but no usable login reaches a
  pickable model on it, and there is no keyless choice. When the list names no
  provider at all, this reason comes only while the vault has no working login
  for language models: otherwise the program may be missing or switched off.
- `switched-off`: the runner lists a model the picker could offer, but a
  settings rule keeps it out.
- Recorded in `../route-keys-withheld-v1`: `keys_withheld` with `categories`. It
  takes the place of `no_login_fits` while the vault doesn't let routing list a
  group of keys that a chat could use, for example `["llm-gateway"]`.
- `unknown-runner`: there is no `empty` member. With no models and no `empty`,
  routing can't say why. Readers should treat an unrecognized reason the same
  way. For example, routing stops saying `list_pending` after three minutes
  without a current list.

The test calls the real handler and compares the JSON and its `SHA256SUMS`
entry byte for byte. To record the pair file and manifest on the build server:

```sh
UPDATE_ROUTE_HEAD_CHOICES_EMPTY_VECTORS="$PWD/head-choices-empty-output" cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(=routing_v1::head_choices_tests::empty_tests::serving_bytes_match_empty_picker_vectors)'
```

Retrieve `empty.json` and `SHA256SUMS` from `head-choices-empty-output/` and copy
them here. With the variable unset, the test compares instead of writing. Check
the manifest with:

```sh
(cd test-vectors/route-head-choices-empty-v1 && shasum -a 256 -c SHA256SUMS)
```
