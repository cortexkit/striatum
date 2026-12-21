# Routing service levels

These examples show how to read service-level choices and outcomes from routing.
Each pair contains the JSON request body (`.request.json`) and the real handler's
JSON reply body (`.reply.json`). Successful replies wrap the payload in `result`;
the refusal has top-level `code`, `message` and `detail` fields. The clock and
generated IDs are fixed for reproducibility. Account and credential identities
are invented; the provider and model IDs come from the catalog.

| File pair | What it shows |
| --- | --- |
| `head-choices` | DeepSeek V4.1 Flash 1214 appears once. Its `service_tiers` lists Standard, Flex, Priority, Spot and Ultra-fast. Fast is permitted by the runner but has no rate, so it isn't listed. The paired Spot ID isn't a separate choice. The three catalog-marked variants appear separately with `pin_only: true`. |
| `select-level` | A pin to the base model with `service_tier: "spot"` returns the base model and `service_tier_chosen: "spot"`. |
| `select-paired-id` | A pin to the paired Spot ID resolves to the same base model and Spot level, without an explicit `service_tier` in the request. |
| `select-automatic` | With no pin or level, routing selects the base model at Standard and omits `service_tier_chosen`. |
| `account-for-level` | A runner asks for an account at Spot without a prior selection decision; the reply returns an account and `service_tier_chosen: "spot"`. |
| `account-for-level-refused` | An unbound request for Flex on the pin-only Flex Spot variant fails permanently with `account_unservable` and `detail.reason: "requested_tier_unavailable"`. That variant has no separate Flex rate. |

To display prices per level, read the base model row in the catalog (for example,
`rate.input.mode.spot` and `rate.output.mode.spot`). These routing replies show
availability and the chosen level, not a per-level price list.

Source: [`service-levels-58f75bc4.json`](../../crates/striatum-module/fixtures/service-levels-58f75bc4.json),
SHA-256 `5edfdf1819a5100b897e1d34e4a76f10ed7945658ad45d72066072ed15c2fc32`.

`SHA256SUMS` covers the request and reply bodies and this README. After an
intentional handler change, regenerate the examples with:

```sh
UPDATE_ROUTE_SERVICE_LEVELS_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(=routing_v1::service_level_samples_tests::service_level_handler_samples_match_byte_for_byte)'
```
