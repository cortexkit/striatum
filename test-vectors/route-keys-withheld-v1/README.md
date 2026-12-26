# What routing answers when it may not list the vault's keys

The vault gives each program only the groups of keys that a permission allows. It
leaves the others out without a refusal, but names the permissions it applied. So
routing can tell a missing key from one that it isn't allowed to see.

`withheld.json` holds named request/reply pairs from the routing handler, with an
invented company gateway whose key is in the vault while routing lacks the
permission `llm-gateway`. Each `reply` is the body of a Response or an Error.

- `head-choices`: `empty.reason` is `keys_withheld`, and `empty.categories` names
  the groups in the vault's words. It takes the place of `no_login_fits`. A reader
  that doesn't know the reason treats `empty` as missing.
- `account-for`: `auth_required` with `detail.cause: "keys_withheld"` and
  `detail.categories`. Any other `auth_required` has no `cause`.

Two more answers use the same words and aren't recorded here:

- `route.settings_page` has the member `keys_withheld`, for example
  `["llm-gateway", "media-provider"]`, whenever a group is withheld, also beside
  working plans. It is absent otherwise.
- A request for a media engine gets the same `auth_required` with
  `"categories": ["media-provider"]`.

A person ends it by giving AI Model Routing the permission `list` for these groups
in the vault. Routing watches the vault's list and notices by itself.

The groups are `llm-provider`, `llm-gateway` and `media-provider`.

The test calls the real handler and compares both files byte for byte. To record
them on the build server:

```sh
UPDATE_ROUTE_KEYS_WITHHELD_VECTORS="$PWD/keys-withheld-output" cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(a_withheld_gateway_key_is_named_instead_of_a_missing_login)'
```
