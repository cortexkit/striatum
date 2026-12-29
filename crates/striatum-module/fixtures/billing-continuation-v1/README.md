# Billing continuation wire samples

These are synthetic `route.account_for` request and reply bodies captured from the routing module's frame handler while running routing conformance kit 0.12.32. The cases use separate scratch stores, synthetic credentials, and a local simulated spending owner. No provider or paid call was made. IDs and timestamps come from the capture; they are illustrative, not reusable decisions.

- **Two replacements:** after the offer of `credential-2` is used, the next request names its decision and the same original admission. The router offers `credential-7`, not the first refused key.
- **Top-up does not reopen a key for its old run:** after `credential-1` is topped up and its global block clears, refusal of `credential-2` leaves no eligible key for this run. The hold has no `until_ms`.
- **Spending denial:** `spend_limit_reached` is a recorded continuation hold. Repeating the same request replays the same body without asking the spending owner again.
- **Unanswered spending check:** the error has no `detail` and is not a recorded continuation answer. Once the owner answers, the identical request can get an offer. The denial and both spending checks in the unanswered/retry pair name the proposed replacement key, `credential-2`.

To print new captures on a Linux test server:

```sh
. scripts/test-env.sh
CAPTURE_BILLING_CONTINUATION_SAMPLES=1 cargo nextest run --locked -p striatum-module --bin ck-striatum --success-output final -E 'test(=routing_v1::conformance_tests::routing_v1_conformance_kit_matches_served_checks)'
```

Look for `billing-continuation-sample` lines. Frame types and bodies are captured separately from the transport headers. The sample file omits repeated identical pairs.
