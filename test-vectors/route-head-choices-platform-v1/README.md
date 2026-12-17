# route.head_choices: Thalamus paid providers

Each compact JSON file pairs a `route.head_choices` request with the corresponding
routing Response body (`reply.result`). The samples use a synthetic vault and
catalog, with separate ChatGPT and Claude sign-ins and OpenAI, Anthropic, and
Google API keys. The Thalamus `role.describe {serves:true}` inputs are imported
unchanged in [`thalamus-platform-providers-v1`](../../crates/striatum-module/fixtures/thalamus-platform-providers-v1/README.md).

- `opencode2.json`: `openai/shared-fixture` and `openai-platform/shared-fixture`
  are separate choices. The first is a subscription entry; the paid OpenAI and
  Anthropic entries are `per_token` and pin-only (they can be selected explicitly
  but are not automatic picks).
- `pi.json`: Both `openai/shared` and `anthropic/shared` appear alongside their
  `-platform` counterparts. The paid choices are `per_token` and pin-only;
  Google/Gemini is also available on its API key.
- `SHA256SUMS`: SHA-256 hashes of both pairs.

Regenerate from the worktree root on the build server:

```sh
UPDATE_ROUTE_HEAD_CHOICES_PLATFORM_VECTORS="$PWD/head-choices-platform-output" cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(=routing_v1::runners::serves_cache::thalamus_platform_providers_tests::paid_platform_head_choices_match_published_vectors)'
```

Retrieve `opencode2.json`, `pi.json`, and `SHA256SUMS` from
`head-choices-platform-output/` and copy them here. Setting
`UPDATE_ROUTE_HEAD_CHOICES_PLATFORM_VECTORS=1` writes in place on machines that
allow it. With the variable unset, the test calls the real handler and compares
the regenerated pairs and manifest byte for byte with the published files.
Check the manifest with:

```sh
(cd test-vectors/route-head-choices-platform-v1 && shasum -a 256 -c SHA256SUMS)
```
