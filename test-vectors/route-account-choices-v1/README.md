# route.account_choices samples

Each JSON file pairs one `route.account_choices` request with the reply routing
sent (`reply`, the whole `{"result": …}` response body) or its refusal
(`refusal`, the error body with `code`, `message` and `detail`). Files are
compact JSON with one trailing newline. `SHA256SUMS` lists every sample.

All identities are synthetic. The vault listing behind them has:

- `anthropic`: a sign-in with email, org name and plan (`acct-anthropic-a`); a
  sign-in the vault marks `needs_reauth` (`acct-anthropic-b`, the unusable
  case); and an API key the vault lists without an account id, so its account
  id is its credential id (`apikey:anthropic:example`, kind `api_key`).
- `anthropic-gw-example`: a company gateway login, listed by the vault under
  the `gateway` auth method in the `llm-gateway` category with no account id,
  so its account id is its credential id (`gateway:anthropic-gw-example`, kind
  `gateway`).
- `openai`: two seats sharing one workspace account id
  (`acct-openai-workspace`), so one account carries two `sign_ins`.
- Rows routing never ranks, which appear in no reply: a revoked sign-in, a
  media-only key and a key mapped to no provider.

The API key and the gateway login fill every field a vault listing row can
carry (`email`, `org_name`, `plan`), to pin that each reaches the reply
whatever the login kind; real vaults usually report no plan for a key. The
vault listing has no display-name field for a key, so no sample has `label`.

| File | Case |
| --- | --- |
| `every-provider.json` | Operator route (local, direct, not an agent's), no filter: every provider in provider-id order, every account in `account_id` order, including the `api_key` account, the `gateway` account, the `needs_reauth` sign-in and the two seats sharing one id. |
| `provider-filter.json` | `provider: "anthropic"`: one provider, with the sign-ins and the `api_key` account. |
| `gateway-account.json` | `provider: "anthropic-gw-example"`: the `gateway` account alone. |
| `unknown-provider.json` | A provider routing has no accounts for: `providers: []`. |
| `unknown-member.json` | A request member the op does not define: refused `invalid_request`. |
| `not-ready.json` | Before routing's first vault listing: refused `routing_not_ready` with `retryable` and `retry_after_ms`. |
| `agent-scoped-refused.json` | A direct route bound under an agent's scope: refused `not_permitted`. |
| `paired-app.json` | The app used a paired computer's connection through Connected Devices: admitted, same reply as `every-provider.json`. |

The test `routing_v1::account_choices_tests::recorded_samples_match_the_handler`
fails when a recorded file no longer matches the handler's bytes. To re-record
after an intended change, run it with `UPDATE_ROUTE_ACCOUNT_CHOICES_VECTORS=1`
(rewrites this directory) or set the variable to another directory:

```sh
UPDATE_ROUTE_ACCOUNT_CHOICES_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(=routing_v1::account_choices_tests::recorded_samples_match_the_handler)'
```
