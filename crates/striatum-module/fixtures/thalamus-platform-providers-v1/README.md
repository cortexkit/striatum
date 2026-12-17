# Thalamus paid provider routing samples

Each reply is the body returned by Thalamus's runner dispatch for
`{"method":"role.describe","params":{"serves":true}}` on a harness-less binding.
Both samples use synthetic catalog rows. An offline OpenCode 2.5.1 probe
did not establish a paid-provider connection from provider configuration alone, so
the sample does not verify paid-provider discovery on the real host. No sample uses
the published sign-in packages, real credentials, or either paid service.
The separate `real_hosted_pi_paid_platform_serves_lists_the_exact_catalog_models`
test passed with pinned Pi 1.10.0 and a fixture `models.json`, without sign-in.

The samples include a model ID shared by paid providers and a subscription provider
(`shared-fixture` on OpenCode 2 and `shared` on Pi). The `serves` lists keep the provider
name and exact ID together, and neither paid provider advertises `"all"`.
The replies advertise availability, not wire families. The paid wire families are
`openai.responses` and `anthropic.messages`, respectively.

Set `THALAMUS_RECORD_PLATFORM_SERVES=1`. For OpenCode 2, run
`paid_platform_opencode2_dispatch_advertises_synthetic_catalog_rows` and capture the
JSON after `PLATFORM_SERVES_OPENCODE2`. For Pi, run
`paid_platform_pi_catalog_lists_exact_ids_and_preserves_existing_provider_rules`
and capture the JSON after `PLATFORM_SERVES_PI_SYNTHETIC`. Use nextest
`--success-output immediate` to show the passing tests' stdout.
Verify the saved replies with `shasum -a 256 -c SHA256SUMS` from this directory.
