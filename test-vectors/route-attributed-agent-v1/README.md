# Agent attribution on image account decisions

These are synthetic JSON bodies, not transport headers. `head.bind.json` and
`worker.bind.json` are the daemon's `route.bind` requests to routing. Both keep
`reserved:colliculus` as the caller. The head stamp names `agent_id`; the worker
stamp has `call_mode: "codemode"` on the bind and names `run_id` and
`on_behalf_of_agent` in its scope attributes, without an `agent_id`.

On each bound route Colliculus sends `select-media.request.json` (`route.select`
with `kind: "image"`), then redeems the selected engine with `route.account_for`. The two
`*.account-decision.json` files are the exact stored account decision JSON.
Only the daemon's stamp supplies `attributed_agent`. It does not grant consumer
or account access and is not included in any reply. Model-route selection rows
are unchanged: their explanation and scoring JSON are exposed by the operator
form of `route.explain`, and there is no private attribution field on those rows.

## Regeneration and verification

Run the real-handler test with writable sources:

```sh
UPDATE_ROUTE_ATTRIBUTED_AGENT_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(=routing_v1::engines_tests::attributed_agent::scoped_image_calls_attribute_account_decisions)'
```

Without the update variable, the test compares exact bytes and verifies the
manifest. The clock is fixed at epoch millisecond `1800000000000`.
`SHA256SUMS` covers the JSON files and this README, sorted by filename.
