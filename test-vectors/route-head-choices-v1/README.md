# route.head_choices v1 (routing 0.7.11)

Each JSON file is a request/reply or request/refusal pair captured through the real routing handler.
Except for `broca-live-catalog.json`, the pairs use a stand-in catalog (version 41),
vault accounts, plans and runner declarations.
A reply pair has `request` and `reply` keys: `reply` is decoded from the handler's
Response frame body and contains the `result` envelope. A refusal pair has
`request` and `refusal` keys instead: `refusal` is the exact Error frame body,
including its field order, with `code`, `message` and `detail` at the top level
and no `result` envelope. Each pair is compact JSON without a trailing newline.

These samples use the routing 0.7.11 contract: `catalog_version` is a string,
`billing` is `subscription` or `per_token`, and arrays use bytewise ordering.
Every caller can read choices, without operator authorization. An unknown runner
or one that cannot start heads receives an answer with an empty `models` list.
The optional request `harness` narrows the runner's reach using its declared
`harness_limits`; a hosted harness without an entry inherits runner-level limits.
An unhosted harness receives `no_route` with detail reason `harness_unavailable`.
The contract is also pinned by
`crates/striatum-module/fixtures/replay/head-choices-difference-9.golden.json`;
that replay uses a different catalog and model set.

- `with-tiers.json`: declared runner, an automatic subscription entry, head reasoning default and standard/fast tiers; ultrafast is absent because the runner cannot apply it.
- `without-tiers.json`: the same model reach on a runner without tier support, so only standard is offered.
- `policy-excluded.json`: a runner reaches the blocked model, but head `not_for` policy leaves it out.
- `pin-only.json`: a person can pick the pin-only model, with no invented default reasoning level.
- `pin-only-pay-per-token.json`: a pin-only model on a runner that can use only the API key, not the subscription credential. The filename is retained from tag `route-head-choices-vectors-v1.1`; the wire billing value is now `per_token`.
- `unknown-runner.json`: an undeclared runner receives an empty `models` list.
- `non-starting-runner.json`: a declared runner with `starts_sessions: false` receives an empty `models` list.
- `harness-narrowed.json`: `harness-runner` hosts `opencode2` and `claude-code`, defaults to `opencode2`, and reaches both OpenAI and Anthropic at runner level. The request selects `claude-code`, whose `harness_limits` allow only the `anthropic.messages`/`oauth` pair and explicit provider `anthropic`, so only `anthropic/claude` is listed.
- `harness-runner-wide.json`: the same runner with `harness: "opencode2"`. It has no harness-specific limits, so both Anthropic and OpenAI models are listed.
- `harness-unavailable.json`: the same runner with `harness: "pi"`, which it does not host. The refusal pair captures `no_route` with `detail.reason: "harness_unavailable"`.
- `broca-live-catalog.json`: a phone picker sample with 25 models, including subscription and per-token entries, pin-only models, and fast tiers.
- `api-key-alias-only.json`: Model Runner serves `openai-platform/a-head`; the only vault login is an API key, so the picker shows one pin-only per-token model.
- `api-key-alias-and-sign-in.json`: OpenCode 2 on Third-Party Harnesses serves both the canonical model and the alias; the sign-in and API key produce separate subscription and per-token rows.
- `company-gateway.json`: the selected harness serves a company gateway; the gateway remains a pin-only per-token choice under its own provider ID.
- `SHA256SUMS`: SHA-256 hashes of every JSON sample in this directory.

The published Broca sample was first produced from live picker inputs. The test
now reproduces it byte-for-byte using
`crates/striatum-module/fixtures/synthetic-head-choices-broca-inputs.json`.
The synthetic inputs retain the published catalog version and model identities
so the same wire reply can be checked without the live configuration or roster.

The API-key samples use `api_key_alias_fixture` in
`crates/striatum-module/src/head_choices_tests.rs`: the vault maps the key to
`openai-platform` with `serves: ["openai"]`, and the selected runners list that
alias. The gateway sample uses the synthetic mixed gateway and direct-key
fixture in `crates/striatum-module/src/routing_v1/gateway_tests.rs`, narrowed to
the harness that serves only the gateway. All three are captured from real
handler Response frames by `serving_bytes_match_tagged_vectors`.

Regenerate from the worktree root. The remote build server cannot overwrite
tracked files, so write to a separate directory:

```sh
UPDATE_ROUTE_HEAD_CHOICES_VECTORS="$PWD/head-choices-vector-output" cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(=routing_v1::head_choices_tests::serving_bytes_match_tagged_vectors)'
```

For a remote job, use `return_paths` for the generated JSON files you need and
`SHA256SUMS` under `head-choices-vector-output/`. Copy the intended updates into
this directory. Setting `UPDATE_ROUTE_HEAD_CHOICES_VECTORS=1` writes in place
when running on a machine that allows it. Without
`UPDATE_ROUTE_HEAD_CHOICES_VECTORS`, the same test regenerates the pairs
in memory and fails on any byte or digest difference, with no normalization of
the published samples. Check the captured files with:

```sh
(cd test-vectors/route-head-choices-v1 && shasum -a 256 -c SHA256SUMS)
```
