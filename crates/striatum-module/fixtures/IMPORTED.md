# Imported consumer fixtures

These byte-for-byte contract snapshots keep routing tests independent of the
producer checkout. Source: the agent runtime's repository at commit
`3de63a65ddde07b09128808f24d0f8a54da60072`. The root `test-vectors/route-*`
folders are routing-produced samples; these are frozen consumer inputs.

One kind of text differs from the source: on 22 Dec 2026 the evidence texts of
`plan.prices` rows were replaced by Fusiform's shorter wording in every copy of
its samples, with Fusiform's own script. The old wording described measured use
of real accounts. Values, dates, keys and formatting are unchanged, and the
checksums here are those of the shortened files.

| Source path | SHA-256 |
| --- | --- |
| `test-vectors/broca-service-tiers-v1/role-describe-live.json` | `dd0ef1d533f267ea3422e508c7e16f7ece51239fcc93580924572c610bf8e581` |
| `test-vectors/broca-turn-system-v1/before/role-describe.response.json` | `8eaaed6189f1b126f6896e5de87471b9a03291f1b56dea50ab7ba6273d6b0572` |
| `test-vectors/broca-turn-system-v1/after/role-describe.response.json` | `e9f31acc936fd1dc3e5d81240baaa2b62e9d028beed05b2d60215394592676f1` |
| `test-vectors/broca-contract-0748-v1/role-describe/role_describe_reader.json` | `a5b25b2eb1323f66af9961913ecfafcb547740db2fe19cd5df98cf602a8d92dd` |
| `test-vectors/broca-contract-0748-v1/role-describe/role_describe.json` | `696198c703d4d2e613f90bd7c3b1415e7fb7892a11ed202fe08796e171ad46bb` |
| `test-vectors/broca-contract-0748-v1/role-describe/role_describe.head_additions.json` | `ea87d4ab7cdf518af3d9bc225364345b449fcec4a7980c3384e2b65df5c9fef6` |
| `test-vectors/broca-head-selection-v2/before/role.describe.json` | `a60bf6a845d06480de6c01bf2555e9b51972e1e43f5547873268df7669ee3d14` |
| `test-vectors/broca-head-selection-v2/before-routed/role.describe.json` | `8488a915fe0bb8a8ac828d9969a475728e7a8554ddee704802b600e698789f86` |
| `test-vectors/broca-head-selection-v2/after/role.describe.json` | `d6f2aaeb1a8b7421a11170f5fda7cd186d602e7fdc28bdf572cab3355984a52a` |
| `test-vectors/diagnostics-findings-v1/request-empty.json` | `85e09268d9303b5e1863c341c3577ea77ecbea4d46eaafc7419c513109b41680` |
| `test-vectors/diagnostics-findings-v1/request-window.json` | `01e32754c10783ceb1f1b9f2a61a0376888e772106de75b139d863bc55130042` |
| `test-vectors/diagnostics-findings-v1/request-max-window.json` | `f5b7c7eadac60e9eb0d41a9235ac95d53c21e095a384cec521a653c5cbb8f43e` |
| `test-vectors/diagnostics-findings-v1/reply-routing-unscored-admissible-model.json` | `2004f223e3b8393ce9a74cebbeab9bc67118f8416b7368287458c3ebd88b7771` |
| `crates/prefrontal-core-module/fixtures/routing-wire/catalog-seed.json` | `248b2303db08ab319b6d3c25dc1f31fef8360e69dab367be0eb1cb3a3cb38284` |
| `crates/prefrontal-core-module/fixtures/routing-wire/states.json` | `7764f333ede371a21628f8b241d8ad21eb133c4ed90e654d9f8d3b60281018ef` |
| `crates/prefrontal-core-module/fixtures/routing-wire/panels.json` | `460ffaf99610412ea664e2a599c152cad5d63e024b7e500484f3b098b36b8540` |
| `test-vectors/broca-request-invalid-v1/run_status.request_invalid_openai.json` | `cb03a7ce9d9fa35ff201b6efc4ce3824ab1bdd18da3594bd5c130c8878a86f25` |

## Model Runner retirement observations

`broca-model-retired-prepin/examples.jsonl` is the Model Runner's supplied
pre-pin recording (`contract-ref/broca-model-retired-prepin/examples.jsonl`),
copied byte for byte. Its SHA-256 is
`82d6ef330aa5cf6409073ca948a136233f6ccbeaafaba4df061b078ea12bae2f`.

## Spending Tracker owner replies

`budget-owner-v1.2/` copies the supplied Astrocyte publication at tag
`budget-owner-v1.2`. Astrocyte's `budget_owner_v1_samples_round_trip_through_dispatch`
test checks the samples against its management dispatch. The replies retain
the owner's `result` envelope and fixed example hold and card IDs. The source
`SHA256SUMS` was verified before the selected replies were copied byte for byte.

| Imported path | SHA-256 |
| --- | --- |
| `budget-owner-v1.2/repeat-allow.reply.json` | `eba01da98f5c4bf629aea7c3bf03a06d34fac6041344d59d048973c7c4173332` |
| `budget-owner-v1.2/allow-no-hold.reply.json` | `e7a27fc7b6b569f965e3435892998968389be549acbea85952a374231ff70d18` |
| `budget-owner-v1.2/refuse.reply.json` | `fe393ded175b5c3c87750762ba1ed6481f1da1ec7fc36973c583e6e3c0cfed2b` |
| `budget-owner-v1.2/pending.reply.json` | `82d00dd9146ec03c8c7d4e731e2056a23c36e79c2800425ec443e565ec12e5c9` |
| `budget-owner-v1.2/zero-estimate.reply.json` | `70f3761848ed8994179ca54f2edf8da4f3a384de42319f34de73f81ed22d1fa7` |
| `budget-owner-v1.2/release.reply.json` | `71fd7dfdcf172dba981a5902fa06a8674c1eea6ce6fec8f07d09d89110edf3af` |

## Daemon catalog state during an accepting drain

`catalog-state-v1/` contains four byte-for-byte daemon replies from Subconscious
commit `cbb95ed5`, tag `catalog-state-v1`, source `vectors/catalog-state-v1/`.
The upstream `SHA256SUMS` was verified before import (manifest SHA-256
`24127e12c2f2a1d82d6415bc4b345ec8c08cba0c6027b814667919e8a30d8b3d`). The
recorded module has no routing declaration or `nonce_verified` mark. Select tests
add a routing manifest declaration to the decoded rows and set `nonce_verified`
only on the decoded live rows; the imported replies are unchanged.

| Imported path | SHA-256 |
| --- | --- |
| `catalog-state-v1/catalog-list.running.reply.json` | `5d671e615e3b9a41074e4ac65db06b728f317f0318f62ea6cfbdba45a8597f01` |
| `catalog-state-v1/catalog-list.accepting.reply.json` | `e26660e4aaf4a76e9d8fd79bd49b11f6a5c285d27e1d03038c2f8278ecedef92` |
| `catalog-state-v1/catalog-list.warming.reply.json` | `eae3f6cf353846b02d6f024d8ece16222ad0f2d4f4f0e050406548a388f8fec1` |
| `catalog-state-v1/catalog-list.replaced.reply.json` | `0bec9d58690695a324c9e3000d66d0904ebd4181ca5850687abfef17ca7b740b` |

## Synthetic replacements

- `synthetic-routing-config.jsonc`: synthetic settings in the form from before the first release. The routing baseline pins its bytes; nothing loads it.
- `synthetic-settings.json`: the same settings in today's form, for account-class tests.
- `standard-settings.json`: settings that name one runner and every consumer of a full installation, for tests that need consumers but no limits.
- `synthetic-head-choices-broca-inputs.json`: synthetic catalog, billing-plane, settings, runner-tier, and vault inputs that reproduce the published `route.head_choices` reply.
- `synthetic-insula-usage-claude.json`: synthetic Insula `usage.get` reply with five accounts and short, weekly, and per-model windows.
- `synthetic-insula-usage-opencode-go.json`: synthetic Insula `usage.get` reply for a bare OpenCode Go key, with a monthly window that names its period without declaring a fixed duration.
- `synthetic-claude-head-reserve.json`: synthetic weekly quota and saved resets for worker admission at the head reserve.
- `synthetic-pi-worker-subscription-reserve.json`: synthetic weekly quota and worker requirements for comparing `route.select` across harnesses.
- `synthetic-routing-reserve-outage.json`: synthetic Insula usage entries and a competing provider wall for pooled reserve pricing.
- `synthetic-astrocyte-multiplier-report-v1.json`: synthetic `spend.multiplier.report` in the served v1 shape, with two provider observations and their daily series.
- `synthetic-astrocyte-account-multiplier-report-v2.json`: synthetic `spend.multiplier.report` v2 with five account-joined plans.
- `synthetic-astrocyte-account-multiplier-report-v2.README.md`: notes on the synthetic account-joined report cases.
- `synthetic-astrocyte-credential-multiplier-report-v2.json`: synthetic `spend.multiplier.report` v2 with seven plans, including two credential-only joins.
- `synthetic-astrocyte-credential-multiplier-report-v2.README.md`: notes on the synthetic credential and account join cases.
- `synthetic-fusiform-plan-prices.json`: synthetic `plan.prices` reply with priced, unpriced, and measured quota-value rows.
- `synthetic-daemon-catalog.json`: synthetic `catalog.list` reply with a `media-provider/v1` slot and two transcription engines.
- `broca-output-cap-harness-1124/synthetic-unsplit-routing-slot.json`: synthetic `routing/v1` slot for the single-harness case.
- `contracts/diagnostics-findings-v1/reply-routing-findings.json`: imported diagnostics reply with only its credential reference changed to a synthetic one (SHA-256 `3ba5a1f519d40b87c3c78e91b68b4ce155f4c6ea89ea73c0a93a37daf2e40871`).

## Voice-module realtime dictation and voice-front declarations

`colliculus-5b/` preserves the supplied declaration snapshots byte for byte from
the voice module's repository at commit `5ccd00f69eb93d7515b4e3b45938ca751bf00098`.
Its `PROVENANCE.txt`
records generation by `service::sets::tests::write_declaration_goldens`, using the
real handler and manifest with priced, keyed model rows,
including `gpt-realtime-2.1`.

Before import, the supplied `SHA256SUMS` was verified against the independently
provided digest below, then every artifact was checked against that manifest.
The manifest and provenance are retained alongside the JSON inputs. The prose
provenance and manifest were edited for publication; the JSON samples are
unchanged (upstream provenance SHA-256 `34332247a2606f54598ae67a89929f990af41a79fdcaf0b84efa42fc55457b0c`,
upstream manifest SHA-256 `4c74fa6cff5438da8e0b98a87e80a1365e778aa2063d098d647a9d24ebcd574a`).

| Imported path | SHA-256 |
| --- | --- |
| `colliculus-5b/routing-v1-declaration.json` | `be5266ca59b114e19dc9bebead17d816f7a30268c7bdce67b55b10068ac1a508` |
| `colliculus-5b/media-role-describe.json` | `4f9856a6c68ac918e645b2cef2419b17625469b61cfbc64b11723a6991d5e7cd` |
| `colliculus-5b/PROVENANCE.txt` | `706fae69ed30820beffb783265f9e742c24d10f653804d169fd25ddf748b22bb` |
| `colliculus-5b/SHA256SUMS` | `e24016bdf95ee408cfab6c8c9aa2a6015b44ce34790da95767492768093378fd` |

## Token-relay parent-linked phone-call forks

`thalamus-route-fork-of-v1/` copies the supplied relay request and hold-envelope
samples byte for byte from the token relay's repository at commit
`07093f5525ca78b2341cf65dbc0e1c7268dfd328`. Its provenance
records capture by
`routing::tests::fork_of::fork_of_uses_the_newest_parent_and_inherits_its_head_turn`.
The data is synthetic. The request is the exact compact params body, not a
method envelope; the hold sample wraps the error body in `error`.

Before import, the manifest's own SHA-256 was checked against the independently
supplied prefix `73031db3`, and then both files were verified against the manifest.
The reader tests send the request bytes unchanged through routing's v1 handler.

| Imported path | SHA-256 |
| --- | --- |
| `thalamus-route-fork-of-v1/request.json` | `a96e194685b92151f7ceceed5e0dafc580ed3b0f5836b43d6d14fe5299151a36` |
| `thalamus-route-fork-of-v1/hold-answer.json` | `94b1c12960b67c9841db267888af00a66fe847bf9a2911ea0c85c7ff395c54f8` |
| `thalamus-route-fork-of-v1/SHA256SUMS` | `73031db341c99611a1a92e71b8fea6fdec1bf7ef72fdbcbe9d74b5b731ffe4ac` |

## Token-relay capacity wait

`thalamus-capacity-wait-v1/request.json` and `thalamus-capacity-wait-v1/re-ask.json`
are imported `route.account_for` params with synthetic admission IDs and a synthetic conversation key.
The [README](thalamus-capacity-wait-v1/README.md) describes the retry case;
`thalamus-capacity-wait-v1/SHA256SUMS` pins the updated bodies.

## Per-kind and caller-local media grades

`quality-grades-prefix-v1/` copies Fusiform's real-serializer samples byte for
byte, supplied by its owner from Fusiform commit `a4e36712`, source path
`crates/fusiform-module/fixtures/quality-grades-prefix-v1/`. The older-prefix
refusal is the owner's additional live older-Fusiform capture. The supplied
manifest was verified before import.
Its updated `SHA256SUMS` covers all four JSON files and has SHA-256
`8831211c65f0bfabe3e6d9fb6642659f07602108481b2a8e64325801b9c58fc8`.
The byte-pinned decoder tests retain the grade spelling `72.50` in the fixture.

`quality-grades-prefix-v1-c478bb11/` copies the four supplied samples and
`SHA256SUMS` byte for byte from Fusiform `c478bb11`, branch `train/store-only`.
The manifest SHA-256 is `3574482d6164dcba57dedbfcd2bf26862b130be11244aeb6c498995b3dbcdc05`.
The two-entry sample records both grades as `graded_by: "user"`; the other
three samples are byte-identical to those in `quality-grades-prefix-v1/`.

`colliculus-voice-message-demand/routing-v1-declaration.json` is the supplied
output of the voice module's own routing/v1 declaration serializer, copied unchanged
together with its `SHA256SUMS`. Its SHA-256 is
`2fa96a8a79cdfa1213d8560e2df73bdcb200cd672fb47ee29029972feff466ba`.
The declaration sets `colliculus.voice_message` to IQ 75 without a mode member;
the approved-values ranking test loads these bytes through the real reader.

The earlier `served-payloads.json` capture has one explicit consumer fixture
port: `catalog.get — operator transcription grade` renames `quality.grade` to
`quality.grade.transcription`, preserving `87.500` and every other byte. The new
digest is `f1db41fcacab26fba926e7ddc98822336dd07cde1cda9c01dae29ef192558723`.
`catalog_fixture_port_changes_only_the_media_grade_key` reverses that rename and
checks the original capture's digest, proving that no other fields changed.

## Worker-runner route-fact observations

`broca-route-fact-1119/` contains byte-for-byte copies of the publications from
the worker runner's own publisher for `admission_started_body` and `run_finished_body` on
account `box_test`. Before import, the
manifest's SHA-256 was checked against the digest prefix `fe0c7bee24ea1441`
provided with the captures, then the original files were verified against the
manifest.

| Imported path | SHA-256 |
| --- | --- |
| `broca-route-fact-1119/admission-started.json` | `822af034833b1a778faba2874f88fe9a3b06e2ef3e9f7b703cc1627bd1cbba3b` |
| `broca-route-fact-1119/run-finished.json` | `6a610abf8ceea85ad3c953a7ea9f41fb844248a1f9cd7184f301867bbeeb9a87` |

## Token-relay route-fact observations

`thalamus-bus-route-fact-v1/` and `thalamus-bus-route-fact-v2/` copy the supplied
token-relay bus observation bodies byte for byte. Each body was verified against its
source `SHA256SUMS`; the tests use those body digests as the transport headers.

| Imported path | SHA-256 |
| --- | --- |
| `thalamus-bus-route-fact-v1/typed-success.json` | `bdb59cf0af248f2f669554ae1741e06bfd8f9b25db5c6d4ee8830161cc46b63e` |
| `thalamus-bus-route-fact-v2/mixed-headers.json` | `389e3b7dde17afc7995b98729ca2ac01d2a833b21f245faca63cd76bea0c4009` |
| `thalamus-bus-route-fact-v2/all-headers-dropped.json` | `880027a45706c78c2c9fafdab55c19c90e9672b93b304f0d5f96aa9a8a995ecb` |

## Daemon project settings views

`subc-project-views-v1/` preserves the byte-for-byte capture from a real
`ck-subc` built from commit `f55cc24e5062e46cb790dabcaf7430b82bbc4b93` on Linux.
The rig used the daemon's `crates/subc-client-rs/tests/real_daemon/project_config.rs`
helpers and an invented `example-router` module in isolated test state. The capture
README identifies the exchange for each frame, and `SHA256SUMS` was verified
before import. The tests use the frames without rewriting their module or project
IDs.

## Claustrum scoped credential listing

`claustrum-list-scoped-v2/list-scoped-v2.json` copies the vault's
`credential.list_scoped` vectors byte for byte from Claustrum commit
`d85f4a01` (`list-scoped-vectors-v2.3`).
The `learned_org` case includes a top-level `org_id` on an Anthropic API key
with no account identity. SHA-256:
`4ff7e45c2839f71873c1ca12ffe5ea3e15d35897e3610bb884a26a6f0329b691`.

`claustrum-list-scoped-claude-combined-account-v1.json` copies the Credential
Vault's `credential.list_scoped` reply byte for byte from the
`claude-combined-account-1204` capture recorded 4 Dec 2026. The active Claude
login has a combined account UUID and organization UUID. SHA-256:
`cc512b43c3dbc7bff585e24ed8c681fe171733df5b52debf325077e3aa59262e`.

`claustrum-get-scoped-claude-org-identity-v1.json` and
`claustrum-list-scoped-claude-org-identity-v1.json` copy the synthetic
`credential.get_scoped` and `credential.list_scoped` replies byte for byte
from Claustrum commit `a3e31788` (`claude-org-identity-v1`). Both include the
person and organization ids alongside the combined account id. SHA-256:

- Get: `2e45527258c1dc9af997dc9e9fbc5d03015f50ffcd8a1a801d2ae660f3471429`
- List: `df03ace8d4637a8c9a445338276f6a09ad39e079df86213060ec7d0e0834777c`

## Usage Limits ChatGPT seat identity

`insula-person-id-v1.1/` copies the two supplied `usage.get` replies from
`.cortexkit/internal-docs/contract-ref/insula-person-id-v1.1/` byte for byte.
They were constructed, not recorded live, for `provider-usage` 0.18.0 on the
commons branch `provider-usage/person-id`. The supplied `SHA256SUMS` was
verified before import (manifest SHA-256
`9ffd39ca3eabc5eeb560491c894c8a9a6202693bbb50141564e25bb3d8d9b932`).

| Imported path | SHA-256 |
| --- | --- |
| `insula-person-id-v1.1/usage-get-two-seats.reply.json` | `6ec922f36b43af5d718936a311ab994d368eef41d04d51a298934b74d5d380ae` |
| `insula-person-id-v1.1/usage-get-person-unknown.reply.json` | `77b4125bc6643962aa2da5135b717bcf73e62201b71e14ffcdc88500a5c24694` |

## Worker-runner split output-cap harness

`broca-output-cap-harness-1124/routing-slot.json` preserves the exact proposed
`routing/v1` role declaration slot supplied by the worker runner. The source
byte count and SHA-256 prefix were checked before import.

| Imported path | Bytes | SHA-256 |
| --- | ---: | --- |
| `broca-output-cap-harness-1124/routing-slot.json` | 2191 | `168755640c483cbd479e915a103a8f335d39f0d4cc8ab4579da1140c6d6b9987` |

## Worker-runner completion workload declaration

`broca-routing-consumer-quick-1125/` preserves the slots supplied by the worker runner
on 25 November 2026. Both were verified against the supplied `SHA256SUMS`.

| Imported path | SHA-256 |
| --- | --- |
| `broca-routing-consumer-quick-1125/routing-slot.json` | `34c635f021e83df3ddb4509757bcfa3a2cbee53e1c113c38ac449f699e330158` |
| `broca-routing-consumer-quick-1125/routing-slot-with-exclude.json` | `f484398f92aed37e95cec7854bbbf53c2e8eb33538c9c782bd5233b10948e510` |

## Token-relay Claude Fable limit refusal

`route-limit-fable-v1/` copies both route-fact bodies byte for byte. The supplied README
identifies the token relay's repository at commit `913828d41` as the relay source and
`routing::tests::record_route_fact_limit_samples` as the recorder. The source
`SHA256SUMS` (`13f4f22650476d2bcf51e752b2273ce7a32a5c5afa8c7d49cfa95c9db2aac217`)
was verified before import. The admission ID is synthetic and the reader test
uses it for the real harness admission. The test sends the original bodies and
also exercises a copy of the exhaustion body without the two reset members.

| Imported path | SHA-256 |
| --- | --- |
| `route-limit-fable-v1/admission_started.json` | `6c5cde0c334d0e1781b52f7025c116afe40f9ec815626aaa126f6a8bb5bd4f9a` |
| `route-limit-fable-v1/account_limit_exhausted.json` | `e340131fd015890770c01c77d4d7fe91d9eb06138d67ae6c6346506112a4955d` |

## Fusiform models.dev v2 reader check

| Imported path | Source | SHA-256 |
| --- | --- | --- |
| `served-payloads-710f929f.json` | Fusiform `710f929f`, `crates/fusiform-module/fixtures/served-payloads.json` | `0b7e517604cd3974395ad1c3cd11cae5aba02dd2fdac46886479cc4f245a9600` |

## Fusiform combined context-band and mode rates

`combined-mode-band-v1/` copies four rate-filtered `catalog.get` replies from
Fusiform publisher v29's `.cortexkit/internal-docs/research/combined-mode-band-samples/`.
All entries in the supplied `SHA256SUMS` were verified before import; the
manifest's SHA-256 is `308684a774c870c078944446c2108f6376e4ed6477099dc43d77ea9a05556bfa`.
The dated replies bracket a synthetic 2027-02-01 UTC boundary for the Sol
Ultrafast price change, which was originally scheduled for 2027-03-01.
The tests complete the rate-only rows with synthetic non-rate facts for routing;
the recorded replies are unchanged.

| Imported path | SHA-256 |
| --- | --- |
| `combined-mode-band-v1/sol-current.json` | `1f6cec936f0aba3192a8aaf7a98087198d4f01cf5df26c650ecc0e9c255c6d64` |
| `combined-mode-band-v1/astra-current.json` | `43cd0412fc9ed2422c9d5643778446f806ff8691f4cce27ac50a9d3944f7a5c2` |
| `combined-mode-band-v1/sol-dated-before.json` | `ce7241f95c747a556fc83d9f0a0f92002385803d48f191f0786836395656ba93` |
| `combined-mode-band-v1/sol-dated-after.json` | `12f3bd3b904143e2cec6bf2b55150e2a6188ef0e6f81e12aff6ef345a173e60c` |

## Fusiform Antigravity alias login methods

| Imported path | Source | SHA-256 |
| --- | --- | --- |
| `served-payloads-dd928ca5.json` | Fusiform commit `dd928ca5`, supplied served-payload golden | `864f7f7b4875df644cc02e61d15b8dd25ab9c10423cc8812b6488d14d06b97be` |

## Fusiform store-only reader check

| Imported path | Source | SHA-256 |
| --- | --- | --- |
| `served-payloads-c478bb11.json` | Fusiform `c478bb11`, branch `train/store-only`, supplied served-payload golden | `c13863c1aed7311f774b4aff1a9ac24072ab31fa56a75ac74b529f8fe60236db` |

## Fusiform context-window overrides

| Imported path | Source | SHA-256 |
| --- | --- | --- |
| `served-payloads-6f4418dc.json` | Fusiform `6f4418dc`, supplied `served-payloads.json` golden | `1d02152e3a81f12eda878df5098dbd332250c004b51a1d03a76b7e47caabde5a` |

The capture includes the GPT-5.6 Luna ChatGPT context override (872,000) and
the Antigravity Gemini 4 Neon alias override (524,288), but no 500,000 context
reply.

## Fusiform standby rate and seed refresh

| Imported path | Source | SHA-256 |
| --- | --- | --- |
| `served-payloads-813d6a59.json` | Fusiform `813d6a59`, `crates/fusiform-module/fixtures/served-payloads.json` | `d02de7013d5c1828823ff7a1bc17b4bfab8eafed6655dd86db35f3976e93c77f` |

The capture adds `rate.standby.per_second` on `openai/gpt-live-1.2` (a live
session's price while inference is paused) and refreshes the models.dev seed.
`standby_rate_golden_reader_matrix` reads every routing method in it, and
`gpt_live_standby_rate_stays_out_of_routing_prices` checks that the new key
is carried as media rate metadata and leaves the call engine pick, which
routing doesn't price, unchanged.

## Fusiform peak-hour prices

| Imported path | Source | SHA-256 |
| --- | --- | --- |
| `served-payloads-62368b98.json` | Fusiform `62368b98` (protocol 0.107.0), supplied `served-payloads.json` golden | `7dd085efe69f1a58c618b02128e025292ad455b09cc8ee88d9b73f093c25bbe0` |

The capture adds `rate.<role>.window.peak` prices beside the base rates on the
DeepSeek and Ollama Cloud DeepSeek rows, a top-level `time_windows` list of
peak-hour schedules on `catalog.get` and `catalog.history`, the
`rate.<role>.window.<name>` fact family in `catalog.status`, and the
`time windows: …` cases. `time_window_golden_reader_matrix` reads every
routing method in it, and
`time_window_golden_changes_prior_cases_only_by_peak_hour_additions` checks
that every earlier case differs from `served-payloads-813d6a59.json` only by
those additions and decodes identically.
`time_window_cases_read_base_rates_and_keep_peak_rates_out_of_the_basket`,
`peak_hour_rates_stay_out_of_stored_facts_and_quoted_prices` and
`peak_hour_rates_never_stand_in_for_band_or_mode_rates` check that routing
prices the base (off-peak) rates and never reads a peak price as a base, band
or mode rate.

## Voice and Media GPT-Live call engine

`colliculus-gpt-live-4fc120ee/` copies the declaration bytes Voice and Media
generated from its manifest code at `4fc120ee4ef56900e669da0f775d808b39456fe7`
(GPT-Live branch), byte for byte, with its `PROVENANCE.txt` and `SHA256SUMS`
(sha256 `c14de20c49d186a97fbf73813961f2f4ca53a8c0173b100c8a996e9a2e9de92f`).
`gpt_live_call_model_ladders_pick_their_engine_on_the_api_key` places
`colliculus.voice_front_token` under both call models through real media
selection.

## Voice and Media Gemini Live Duplex call engine

`colliculus-duplex-8b121c0a/` copies the declaration bytes Voice and Media
generated from its manifest code at `8b121c0a32c7db0f052363f05caaa925dc22d1b7`
(`gemini-duplex` branch), byte for byte, with its `PROVENANCE.txt` and
`SHA256SUMS` (sha256
`d42df2c7d8cfda319f806171c75437ccada1a97e0f2de599baae196c8f0e124b`).
`duplex_call_model_is_the_only_engine_for_its_calls` places
`colliculus.voice_front_token` under both call models through real media
selection, and removes the Google key.

## Fusiform media wave 1

`fusiform-media-wave1/` copies the four supplied `catalog.get` replies and
the served-payload golden from Fusiform build `d274be5a` byte for byte. The
individual replies were verified against the supplied `SHA256SUMS`.
`media_wave_golden_reader_matrix` reads the full capture.
`media_wave_golden_swap_preserves_llm_picks` joins selected replies with the
same catalog cursor because each golden records independent requests rather
than a single catalog snapshot.

| Imported path | SHA-256 |
| --- | --- |
| `fusiform-media-wave1/fal-flux-3-text-to-image.json` | `2484551057cc56729dd821de620eaadbee23637f78e1523e86337d9cc1f8963c` |
| `fusiform-media-wave1/fal-kling-video-v3-pro-text-to-video.json` | `9a9fe918e90f00277b30f912f473fecc0dc8970561b1170b4f99eea737561713` |
| `fusiform-media-wave1/fal-minimax-speech-02-hd.json` | `c4b52ffb341ab2a5215bf7588e240c15b13e14ef0b229629e86fcc8cda6c7399` |
| `fusiform-media-wave1/replicate-wan-2.2-t2v-fast.json` | `d82e18732b31fced18fc15d178566e86fa2b832b4a8a26ddf751519a52611b8b` |
| `fusiform-media-wave1/served-payloads-d274be5a.json` | `2618f34f16463013a6b3fe61168dbb40d3e01cce781d2209f7e9a8f36add0f42` |

## Fusiform media batch 2

`fusiform-media-batch2/` copies the 14 supplied `catalog.get` replies, manifest,
and served-payload golden from Fusiform build `c2d5806f` byte for byte. The
individual replies were verified against `SHA256SUMS`.

| Imported path | SHA-256 |
| --- | --- |
| `fusiform-media-batch2/SHA256SUMS` | `63496bd97eb6ea41598c7d84fa9bf402f960945a10a1664735cb4591fb5a9c05` |
| `fusiform-media-batch2/served-payloads-c2d5806f.json` | `e4fce108365b7cb24e0275448d0ff4c7fe1f33a60663e869f5ead024a6b2ac19` |

The paired tests compare media selection, service tiers, and the head picker
using the wave-1 and batch-2 served goldens. In both captures, the GPT-6 Luna
Decisions row is fact-filtered and carries neither `existence` nor `wire.api`.
The classifier and head/tier probes complete that row with synthetic facts
and vary only `wire.api` on it. The recorded files are not changed.

## Fusiform Gemini Live reader check

| Imported path | Source | SHA-256 |
| --- | --- | --- |
| `served-payloads-a09bc6cf.json` | Fusiform `a09bc6cf` on master, `crates/fusiform-module/fixtures/served-payloads.json` | `6a6583f11406d9a861aa8154b96e07920e10afc7f59f7a53c335704c0bd2cf1f` |

The supplied golden is unchanged. The reader tests compare it with the earlier
[`c2d5806f` capture](fusiform-media-batch2/served-payloads-c2d5806f.json). The
selection tests use the captured OpenAI and Gemini model replies and add
test-only media declarations for the two Gemini engines.

## Fusiform ordinary catalog video and cached image rates

Source: `crates/fusiform-module/fixtures/served-payloads.json` in Fusiform.

| Imported path | Source commit | SHA-256 |
| --- | --- | --- |
| `fusiform-74103148/served-payloads.json` | `74103148` | `6c528dfd5fc09aab94eadabd443e4cd41b700c4b1640cd0be813d1f3ae05b1a3` |
| `fusiform-74103148/served-payloads.parent.json` | `4ee92cb0` (two-case extract) | `a60bb5a2e05beeecc7ae9314e17437f71f155ce3d0c237cc8f2a91cd7ae6872d` |

The full capture is byte-for-byte unchanged. The parent extract keeps the
GPT Image Flare and GPT-Realtime-2.1 cases byte for byte inside a new enclosing
object. The full parent capture's SHA-256 is
`67c168a7c291209f8b2de704c725b774d7c6cc4b1d910bf8048c1c7d1122d4d3`.

## Worker-runner unpinned llm_classify routing request

The select envelope was copied byte for byte from the worker runner's capture and verified
against its supplied SHA256SUMS. It has no explicit model pin, leaving routing
to choose a model. The other captures are caller-facing results, not routing
inputs.

| Imported path | Source | SHA-256 |
| --- | --- | --- |
| `broca-llm-classify-unpinned-1126/routing-select.json` | Worker-runner capture | `7c4ed39b6f639758aa040c53d6148154b57318f8e63fd3ee399e761715468978` |

## Thalamus runner serves lists

`thalamus-routing-runner-serves-v1/` copies Agent Runner's HELLO runner manifests
and opt-in `role.describe` reply byte for byte. Its README identifies the
capture commits, the shipping HELLO writer, and the OpenCode catalog test.

| Imported path | SHA-256 |
| --- | --- |
| `thalamus-routing-runner-serves-v1/all-harnesses.json` | `2ccb7b9d5041a4c5fe995151b809458624ac3d6220645eabc934b4b161a350e2` |
| `thalamus-routing-runner-serves-v1/opencode2-only.json` | `45b8141f858ec34d9c53cb51ee1647ec07d6f2599b255aa4ac876ee3535ebf6f` |
| `thalamus-routing-runner-serves-v1/describe-serves.json` | `48356960c5ced2483c6a2f93e46a5d4c9526cfbb530374cf9a95a655b9d23496` |
| `thalamus-routing-runner-serves-v1/SHA256SUMS` | `0dc8f5cc0882e44b87a568e03c221461753d121dea0b9d8da8c57078931de768` |

## Thalamus Antigravity runner surfaces

`thalamus-antigravity-surfaces-v1/` copies the shipping HELLO runner entry
and the real OpenCode 2 `role.describe` reply byte for byte from Thalamus
commit `6c2f287f26d63f7cb4d91879b1f03a7d3b9e7024`. The HELLO lists Antigravity
before settings are known; the describe reply was captured with Antigravity
disabled. Source: `.cortexkit/internal-docs/contract-ref/thalamus-antigravity/surfaces-v1/`.
The supplied `SHA256SUMS` was verified before import (manifest SHA-256
`4ebbf6b31abada0e8f7032586515481e40a55fa179ba9b52d4b252db3c3ccd4d`).

| Imported path | SHA-256 |
| --- | --- |
| `thalamus-antigravity-surfaces-v1/routing-hello-runner.json` | `75a41ab4333d9e656864cbfec69965fc5cc4f6c14534122712eb97294ab324f3` |
| `thalamus-antigravity-surfaces-v1/role-describe-opencode2.json` | `0044e552b46eabc9c85b7768df66fe8fd24846777242632580fcf8e656059f98` |

## Thalamus Antigravity runner surfaces v2

`thalamus-antigravity-surfaces-v2/routing-hello-runner.json` copies the shipping
HELLO runner entry byte for byte from
`.cortexkit/internal-docs/contract-ref/thalamus-antigravity/surfaces-v2/`, where
Antigravity now declares `plans`, `submit_tool`, and `final_text` before
settings are known. The settings and OpenCode-only `role.describe` bodies are
unchanged and remain in v1. The supplied `SHA256SUMS` was verified before
import (manifest SHA-256
`7fcba4a1b6c5ddd5ec49aa8a1a75ac0a6fe240572d9258d2e0e665a09104d1cb`).

| Imported path | SHA-256 |
| --- | --- |
| `thalamus-antigravity-surfaces-v2/routing-hello-runner.json` | `0a0d2575adbb71324ff56c3d0ef644477eb753ae1468799073d59fce241b85f0` |

## Thalamus HELLO with equal harnesses

`thalamus-routing-runner-serves-v3/all-harnesses.json` copies the shipping HELLO
runner entry byte for byte, in which all four harnesses declare the same
capabilities. Thalamus supplied it on 24 December 2026; its `SHA256SUMS` was
verified before import (manifest SHA-256
`7f1e369061dad01f827f725ac8886d6375dc00cd1204bd15418611a5b28ebae9`).

| Imported path | SHA-256 |
| --- | --- |
| `thalamus-routing-runner-serves-v3/all-harnesses.json` | `01801d9f365a0ee029dfc0c69df00fadf7ed3debdfd3f9aa9be06231406adef3` |

## Thalamus HELLO with tool-free Pi tasks

`thalamus-routing-pi-one-off-v1/all-harnesses.json` copies the HELLO runner entry
of the version before the one above byte for byte: Pi already takes tasks without
tools, Antigravity doesn't yet. Thalamus supplied it on 24 December 2026; its
`SHA256SUMS` was verified before import (manifest SHA-256
`c1799b05c18e2a3792d742a3b053653c63563fb1363dc2ff892874f564460e22`).

| Imported path | SHA-256 |
| --- | --- |
| `thalamus-routing-pi-one-off-v1/all-harnesses.json` | `6b800c310338d02b21f047c0b5a5316fe3dc59646709095cff66c00698bc4779` |

## Thalamus Antigravity weekly pool walls

`thalamus-antigravity-pool-walls-v1/` copies the two supplied Thalamus
`route.account_observe` bodies byte for byte from
`.cortexkit/internal-docs/contract-ref/thalamus-antigravity-pool-walls-v1/`.
They record the Antigravity gateway's observations for `QUOTA_EXHAUSTED` on
the Gemini and third-party weekly pools. The source `SHA256SUMS` was verified
before import (manifest SHA-256
`3fd0f8a5c12112298b4b36d90885879a86eb0594ed0fee543397258c5e6bf1e2`).
The reader tests replace only the admission and event IDs when sending the bodies.

| Imported path | SHA-256 |
| --- | --- |
| `thalamus-antigravity-pool-walls-v1/gemini-weekly-wall.json` | `9f7a31e9765db5f061bdbff829d42bf08b00361d0d035951520352d84d233a07` |
| `thalamus-antigravity-pool-walls-v1/3p-weekly-wall.json` | `90626b794f204a8ce7c5f534557614dfa192cfaca1994bc404c3f20cbeb33ffc` |

## Thalamus ChatGPT usage-limit routing v1

`thalamus-chatgpt-usage-limit-routing-v1/` copies the relay's three request
envelopes byte for byte from
`.cortexkit/internal-docs/contract-ref/thalamus-chatgpt-usage-limit-routing-v1/`.
Thalamus captured them by running its relay against a stand-in routing peer,
without a ChatGPT sign-in. The supplied `SHA256SUMS` was verified before import
(manifest SHA-256 `a43a9631f74667694590af237162e6a25f74c45a22b0ec37fbf202aeaef5079f`).

| Imported path | SHA-256 |
| --- | --- |
| `thalamus-chatgpt-usage-limit-routing-v1/account-observe-limit.json` | `f98c359df3a1c0eb7dedfd2553312c064e44415e05a37f7fc878b45df22e067e` |
| `thalamus-chatgpt-usage-limit-routing-v1/account-observe-run-finished.json` | `dbc247e87d12c196b8d26d5d81b090f9ba9d7e3f1798c5b3161afbc0ff97fd1f` |
| `thalamus-chatgpt-usage-limit-routing-v1/account-for-continue.json` | `78693f5ec9d512343300ae7c67c4b9e8b0bc2a811877f4a5b1460e01210e7dc1` |

## Thalamus per-harness `role.describe` bodies

`thalamus-describe-530d6c9f9/` copies Thalamus's pinned describe fixtures from
`crates/thalamus-harness-module/src/runner/fixtures/describe/` byte for byte.
The supplied README and all three bodies were verified against `SHA256SUMS`
before import. The bodies omit `serves`; the reader test also adds the complete
`serves` member from `thalamus-routing-runner-serves-v1/describe-serves.json`
to each body to reproduce the opt-in response.

| Imported path | SHA-256 |
| --- | --- |
| `thalamus-describe-530d6c9f9/SHA256SUMS` | `80c0a899ff531b9f33b84d8b32b94d509dcb283fb250bff528d49e505e9d652a` |

## Thalamus Speed declarations

`thalamus-speed-choice-v1/` copies both supplied `role.describe` replies byte
for byte from `.cortexkit/internal-docs/contract-ref/thalamus-speed-choice-v1/`.
Thalamus recorded them with its runner tests at commit `2dea846e8`, enabling
the Speed declaration only in the tests. Both replies were checked against
the supplied `SHA256SUMS` (manifest SHA-256
`c23e85a4c1f8e8a0a7f1766f3dfe1661372af3ef54314d89a5038f3466be2d65`).

| Imported path | SHA-256 |
| --- | --- |
| `thalamus-speed-choice-v1/role.describe-opencode2.json` | `00d88d9dafe11fe789670398be53d347bc1bcda946489d642c539c21b5032153` |
| `thalamus-speed-choice-v1/role.describe-pi.json` | `f7240492fb564b618f5860eee05252c61e1ae7610eb87cf684431e5b832b8921` |

## Thalamus serves with a harness-local Gemini API key provider

`thalamus-serves-google-platform-v1/` copies the four supplied `role.describe`
wire reply bodies byte for byte from
`.cortexkit/internal-docs/contract-ref/thalamus-serves-google-platform-v1/`.
Thalamus recorded them on Linux with a stand-in vault sign-in plugin that
registers a harness-local `google-platform` provider (the paid Gemini API key)
with one model, `gemini-platform-fixture`, on Pi 1.10.0 and OpenCode 2.5.1.
Each recording configures only its own host, so the other host's list is
empty; the `harness-less` files were requested without a bound harness. The
supplied `SHA256SUMS` was verified before import (manifest SHA-256
`9608155e71e293e74e7ebd10048f4993d35919ff8e97881d47c343512be220a0`). Both
OpenCode 2 replies are byte-identical.

| Imported path | SHA-256 |
| --- | --- |
| `thalamus-serves-google-platform-v1/harness-less.pi.reply.json` | `dcdc91722e910d7a7d5306c3bd7709eac2ac1ba3eece9c845f4f345e19ef4153` |
| `thalamus-serves-google-platform-v1/pi.reply.json` | `9fb5f4355f9d59ba0c090501de6d36b03281f2e7eb4e18075c3b844eb25a6e0e` |
| `thalamus-serves-google-platform-v1/harness-less.opencode2.reply.json` | `ce1d73066525c2c885263211244c91bf17ed4efa0f3778fdec87d2ad7bc4a967` |
| `thalamus-serves-google-platform-v1/opencode2.reply.json` | `ce1d73066525c2c885263211244c91bf17ed4efa0f3778fdec87d2ad7bc4a967` |

## Thalamus OpenCode unattended Google login

`thalamus-google-platform-v1.1-unattended-login/` copies the supplied README
and four `role.describe {serves:true}` reply bodies byte for byte from
`.cortexkit/internal-docs/contract-ref/thalamus-google-platform-v1.1-unattended-login/`.
Thalamus recorded them with OpenCode 2.5.1 and the unattended `claustrum-auth`
Gemini API key login, alone and alongside the Antigravity sign-in. The capture
records advertised models, not inference. The source `SHA256SUMS` was verified
before import (manifest SHA-256
`07ee87e184f769fe3bc3acf3ba4c7a8bcdd221dc1f36ccb02210dd091e8b7369`).

| Imported path (relative to `thalamus-google-platform-v1.1-unattended-login/`) | SHA-256 |
| --- | --- |
| `README.md` | `895b004d87292351958c9c4c9f4820b7839cd79cddefa00f9c78e69039c74bc5` |
| `standalone/opencode2.reply.json` | `b32010dfb6224e51176d4d4aaf20abef6827908ff10960e22113597972b81ba7` |
| `standalone/harness-less.opencode2.reply.json` | `b32010dfb6224e51176d4d4aaf20abef6827908ff10960e22113597972b81ba7` |
| `mixed/opencode2.reply.json` | `a0e4a8995527dfbdc2b8bc12ca375bf0d3cb146140a50422e27eb4040a9dbaeb` |
| `mixed/harness-less.opencode2.reply.json` | `a0e4a8995527dfbdc2b8bc12ca375bf0d3cb146140a50422e27eb4040a9dbaeb` |

## Thalamus paid OpenAI and Anthropic provider serves lists

`thalamus-platform-providers-v1/` copies the supplied README and two
`role.describe {serves:true}` reply bodies byte for byte from
`.cortexkit/internal-docs/contract-ref/thalamus-platform-providers-v1/`.
Thalamus recorded them with synthetic catalog rows. Since the request did
not select OpenCode 2 or Pi, each reply contains a map of per-harness lists.
The source `SHA256SUMS` was verified before import (manifest SHA-256
`c4b96da53944d7e355a1a0114aa690ea4ec02ce64c0bdfd7c67ee37734b7260f`).

| Imported path (relative to `thalamus-platform-providers-v1/`) | SHA-256 |
| --- | --- |
| `README.md` | `04d85bd3e152b15748819e7fa6351a0cc0ec491a9fdfed4922c6a5c09e847a6a` |
| `opencode2.reply.json` | `941fbac1b7d44e303ee4ebfbf654ef03502ed8225febc6e70d22f843c924024f` |
| `pi.reply.json` | `4306157109ffe19d5e4cbf212fdb2637abbbafcdf0bc5d10358fd567bc1324ca` |

## Thalamus paid and subscription providers with claustrum-auth 0.6.2

`thalamus-platform-062-v1/` copies ten `role.describe {serves:true}` reply
bodies and `SHA256SUMS` byte for byte from the supplied
`.cortexkit/internal-docs/contract-ref/thalamus-platform-062-v1/`. Thalamus
recorded Pi 1.10.0 (`alone`, `paid-first`, `subscription-first`) and OpenCode
2.5.1 (`paid`, `mixed`) using the published `claustrum-auth` 0.6.2 plugin,
synthetic accounts, and no network or paid requests. Each case contains a reply
with a bound harness and one without. Both Pi plugin orders have identical
bytes for each binding; bound and harness-less Pi replies agree on `serves`
but differ outside it. Both OpenCode pairs have identical bytes.

The source manifest matched SHA-256
`7a0ee36103bed11747498b39116125918bf2d77fb6d64c514896dee8acec020c`;
all ten originals and imported copies matched their entries in the manifest.

## Thalamus OpenCode Go model retirement

`thalamus-model-retired-v1/` copies the supplied README and `route.account_observe`
params byte for byte from
`.cortexkit/internal-docs/contract-ref/thalamus-model-retired-v1/`. Thalamus
recorded the params at commit `a7c056443c9e5495629ee5004d94397297154005`
after accepting a retirement report for the earlier of two held admissions.
The runner-side samples are not routing inputs. All ten source files matched
the supplied `SHA256SUMS` before import (manifest SHA-256
`22bb1668d72e451cefb11f256c657844336e6f326ae86f45b02c78d45e15a82f`).

| Imported path | SHA-256 |
| --- | --- |
| `thalamus-model-retired-v1/README.md` | `2b7fbfc5c2fc3b8dd59016e18f0b250dd4de1afd9ebca7d3120296ba3898591c` |
| `thalamus-model-retired-v1/account-observe.json` | `c6b2e80e3fa589e67e3895156b1736e58433f6c564880dedbb809c2d50209769` |

## Broca runner serves lists

`broca-runner-serves-1126/` copies the supplied Broca HELLO slot and
`role.describe` answers byte for byte. The README identifies their capture by
Broca's real module connection against a synthetic catalog and vault. All four
JSON samples were verified against the supplied manifest before import.

| Imported path | SHA-256 |
| --- | --- |
| `broca-runner-serves-1126/hello-routing-slot.json` | `d11a7a6f00ef76fcf80f8b6e719b71f4417a7e992884c6c5247028979e9bc387` |
| `broca-runner-serves-1126/role-describe-default-before.json` | `6adbe2f178d85bb257eccaba637bbd4eb20fc87fc5f233e6f7222a46947b7110` |
| `broca-runner-serves-1126/role-describe-default-after.json` | `39fbc7fe630d8c3e5d5aed7e477ce1d1f6361d4329077f9a8ae75dc3b705e4e4` |
| `broca-runner-serves-1126/role-describe-serves.json` | `ee737df8a5b7dac07983e1d10433cc62412a4469b5bfe896f64223d5a261bf31` |
| `broca-runner-serves-1126/SHA256SUMS` | `086a261ba4217d9015b2d904d3ac0c892d4f8aa22898440149b9a8e171babb0d` |

## Broca single-harness reader check

`broca-one-harness-1203/` copies Broca 0.4.183's 3 Dec 2026 test-rig output
byte for byte from `.cortexkit/internal-docs/contract-ref/broca-one-harness-1203/`.
The rig ran the real Model Runner against a synthetic catalog. The captures are
the HELLO `routing/v1` slot and the reply bodies from default `role.describe`
and `role.describe {"serves": true}`.

| Imported path | SHA-256 |
| --- | --- |
| `broca-one-harness-1203/hello-routing-slot.json` | `2a69b3d6af26c4f44dbb83b23eecdde6c1b3f532cb0c6ae5a34b18b7a61fe2be` |
| `broca-one-harness-1203/role-describe.json` | `d2c218553bb518c1809e3669ec502e732701b1ae9be9c324c74ae32bebf1c399` |
| `broca-one-harness-1203/role-describe-serves.json` | `894e330b334e5405c64f989c50df9cc9620ba78f98b67a7c5d56de01428b3b81` |

## Astrocyte per-pool plan values

`astrocyte-spend-multiplier-report-v2/` copies Astrocyte's
`crates/astrocyte-module/test-vectors/spend-multiplier-report-v2/` byte for
byte, from Astrocyte commit `c64dfc41` (tag `spend-multiplier-report-v2`).
Its README describes the
cases; the pool ids and plans are synthetic. The files were checked against the
supplied manifest before import; the manifest itself has SHA-256
`d7c7cba095cfe8da67352de2e9c8cad60383542f6888faf7039e32386373114c`, and each file's
own SHA-256 is listed in `astrocyte-spend-multiplier-report-v2/SHA256SUMS`.

## Fusiform per-model service tiers

`fusiform-plan-prices-64bce392.json` extracts four `plan.prices` cases from the
Fusiform repository's `crates/fusiform-module/fixtures/served-payloads.json`,
supplied from commit `64bce392`. The source SHA-256 was verified as
`f4be8206d2ba52e86bf87511fb44f5d2b63f9e92478b76dd6da6bfa0e3004cbe`.
The case bytes are unchanged; only the enclosing object and trailing separator
were adjusted to include just `Pro 200 Sol Ultrafast`, `before model speed tiers`,
`current model speed tiers`, and `every curated row`. The extract's SHA-256 is
`16f6b7fa22e641340a766142aba31e18218aa58eb1ccc87828da493782255882`.

## Fusiform plan-names reader check

`plan-names-v1/` copies two `plan.prices` replies byte for byte from the
Fusiform plan-names reader samples, 3 Dec 2026, `fusiform-protocol` 0.94.0:
the whole-reply `all-providers.json` (14 rows, 10 with `name`, all with
`provider_name`) and the provider-filtered `anthropic.json` (3 rows, all with
both members). Source:
`.cortexkit/internal-docs/contract-ref/fusiform-plan-names-1203/`.

| Imported path | SHA-256 |
| --- | --- |
| `plan-names-v1/all-providers.json` | `340791dff7bf898670b089fbce7e70601a7ef26ad9b360b9b0e7445d73f3e007` |
| `plan-names-v1/anthropic.json` | `6167ec2685389604f48da56c7fbe98f29489e32a885d6ebc45cc72bd4fa96f7b` |

## Fusiform charge-basis reader check

`fusiform-charge-basis-0f7c2103/` copies four `plan.prices` replies byte for
byte from the Fusiform charge-basis reader samples at commit `0f7c2103`
(`fusiform-protocol` 0.102.0): the unfiltered current read with production
charge-basis curation (the pair timeline, the `plan_charge_basis` timeline
and the value in force on 11 plan rows), the unfiltered dated read one
millisecond before the first production charge-basis entry, and two
provider-filtered synthetic reads around a value change (the at-transition
read ends the old values at the new ones' start and carries `review_by_ms`;
the before-transition read carries neither the successors nor the older
entries' `until_ms`). Source:
`.cortexkit/internal-docs/research/charge-basis-samples/`. The supplied
`SHA256SUMS` was verified before import (manifest SHA-256
`cc3a4fcb5fd5ad60ba505fd91150d27e5cb33f102c984dd41f58235cf406f42f`).

| Imported path | SHA-256 |
| --- | --- |
| `fusiform-charge-basis-0f7c2103/current.json` | `8052a3eba1f43cab1b36e4c745452faf0a07b68418b62f84ecc622c20f2fd8bd` |
| `fusiform-charge-basis-0f7c2103/before-entries.json` | `7263f6b0d805504184f65ab9e2ec553f48024c4a7f5cfcc196c4073f69eb0cc1` |
| `fusiform-charge-basis-0f7c2103/synthetic-at-transition.json` | `82e068403d04665cd7013496317d242950eba1206b56a81fb5a754765f40a791` |
| `fusiform-charge-basis-0f7c2103/synthetic-before-transition.json` | `59962cfa9f662a902d1564432466254063607241a15057f8e91ada5d3b5cfff3` |

## Fusiform document-budget reader check

`document-budget-v1/` copies three single-model `catalog.get` replies byte for
byte from the Fusiform document-budget reader samples, 3 Dec 2026. Only
`openai-gpt-6.2-sol.json` carries the new `limit.document_bytes_per_request`
fact (the combined size of all file inputs in one request); the other two pin
the shape without `limit.document_bytes_per_request`. Source:
`.cortexkit/internal-docs/contract-ref/fusiform-document-budget-1203/`.
The large `served-payloads.json` golden from that directory is not imported.

| Imported path | SHA-256 |
| --- | --- |
| `document-budget-v1/openai-gpt-6.2-sol.json` | `94fe7b90cecfd47ac81fa1c23a0f24a096b8ab8a381aac666355ba2ea8ec16a1` |
| `document-budget-v1/openai-gpt-5.4-mini.json` | `6f1f2b5241dbdddfb01b484d0cef3ba7e3ea0138df93369115938423e925527f` |
| `document-budget-v1/anthropic-claude-opus-5-5.json` | `bb1dc0af1cc151ed6ec4e1f5550de726d69ca7d0ecc787956a0bf16e262e22d3` |
| `document-budget-v1/openai-gpt-6.1-sol.json` | `3104eb85af6211034cf54e9a781f5e0baebc5f0d85bb0720bbe046923035d5dd` |

`document-budget-v1/openai-gpt-6.1-sol.json` is the exact `response` value of
the full-row case `catalog.get — cache lifetimes openai/gpt-6.1-sol` from
`.cortexkit/internal-docs/contract-ref/fusiform-document-budget-1203/served-payloads.json`
(one model, `existence: present` beside `limit.document_bytes_per_request`),
with bytes unchanged.

## Fusiform persistent-reasoning reader check

`persistent-reasoning-v1/openai-gpt-6.3-astra.json` is the exact `response`
value of the fact-filtered case
`catalog.get — persistent reasoning openai/gpt-6.3-astra` from Fusiform commit
`b9cddfb3`, `crates/fusiform-module/fixtures/served-payloads.json` (source
SHA-256 `0227fdb5ab7214c8f03c3a14bdd3a07e6859cfb546070fec4ff6b11ffe93aa11`).
The model row carries only `capability.persistent_reasoning: true` with no
`existence`. The reply also carries the `fact_overrides` disclosure and one
login row naming the `apikey` and `chatgpt` auth methods. The five
`catalog.status` replies in the same capture list the new key in
`served_facts`; routing's status reader reads only `catalog_version`, so the
added list entry doesn't reach it.

| Imported path | SHA-256 |
| --- | --- |
| `persistent-reasoning-v1/openai-gpt-6.3-astra.json` | `4473e8642a7ce8ca5bba70725a7463e0d86948a76b72da5240c1f17a2a2b6d3f` |

## Connected Devices phone declarations

`callosum-phone-declarations-1205/striatum.json` copies Connected Devices'
ready-made declaration file for routing byte for byte (dated 5 Dec 2026).
It lists the operations a paired release phone already had by hand grant. The
file matched its entry in that folder's `SHA256SUMS` before import.

| Imported path | SHA-256 |
| --- | --- |
| `callosum-phone-declarations-1205/striatum.json` | `bbd2007286bbe8ed62a2fe4b6c064b7c37e515487a203a0b4bf963edd6104f0a` |

## Connected Devices provider route binds

`callosum-provider-route-binds-v1.1/cases.json` copies four recorded provider
route-bind cases byte for byte.

| Imported path | Source repository | Source tag | Source commit | SHA-256 |
| --- | --- | --- | --- | --- |
| `callosum-provider-route-binds-v1.1/cases.json` | Connected Devices (`callosum`) | `provider-route-binds-vectors-v1.1` | `52521188463c9acec4618026958524c27c0c07b7` | `c797d2f48854bc60b3cac80a753d8325e2712b6df9a1c41f3f8e1f6d1b9679da` |

## Vault ChatGPT per-person identity samples

`claustrum-chatgpt-person-identity-v1/` copies the vault's recorded
`credential.list_scoped`, `credential.get_scoped` and `auth.watch_scoped`
replies over synthetic ChatGPT sign-ins byte for byte: one sign-in before and
after its person is known, two seats of one workspace, and a re-login onto
another seat. The files matched the folder's `SHA256SUMS` before import.

| Imported path | Source repository | Source commit | Source path | SHA-256 |
| --- | --- | --- | --- | --- |
| `claustrum-chatgpt-person-identity-v1/samples.json` | Credentials (`claustrum`) | `c6d99aa4` | `crates/credentials-module/tests/fixtures/chatgpt-person-identity-v1/samples.json` | `adbdec403dccac08213e41254184da9ec735850745bf18970b0e9daa4a17071c` |
| `claustrum-chatgpt-person-identity-v1/README.md` | Credentials (`claustrum`) | `c6d99aa4` | `crates/credentials-module/tests/fixtures/chatgpt-person-identity-v1/README.md` | `eed92c2e12bb560dbf35336824a80f57eaff4027efd88758a86348ebb6f1f330` |
| `claustrum-chatgpt-person-identity-v1/SHA256SUMS` | Credentials (`claustrum`) | `c6d99aa4` | `crates/credentials-module/tests/fixtures/chatgpt-person-identity-v1/SHA256SUMS` | `fa928ed7581b60d4f75cb40a151a7f2dc91a283e37184ddce231ca53fa70dd68` |

## Usage Limits unmetered pools

`insula-unmetered-pools-v1/` copies the two synthetic `usage.get` replies byte
for byte from Usage Limits' (`insula`) `shared-insula-unmetered-v1` reader-check
set (19 Dec 2026): one carrying an `included` Gemini pool and a `pay_as_you_go`
third-party pool beside a second account's 42% Gemini weekly window, and one
carrying an unknown `charge`. Both files matched the source `SHA256SUMS` before
import (manifest SHA-256
`60367f4bb085e78280db975196dd0726b927b51036d54ea3971611bc0efeea72`). The ids are
synthetic.

| Imported path | SHA-256 |
| --- | --- |
| `insula-unmetered-pools-v1/usage-get-unmetered.json` | `9532d1065af56ffba2d61f7c1b81da4914dc888200d25caebd8f69182e947d0d` |
| `insula-unmetered-pools-v1/usage-get-unknown-charge.json` | `4f93164c5714ac1c521f8c6978ee50e5cdaaa5e84c856990bea0695551cef07b` |

## Model Catalog trust record

`fusiform-catalog-trust-v1/` copies the 16 JSON samples, README and
`SHA256SUMS` byte for byte from Model Catalog's (`fusiform`)
`fusiform-catalog-trust-v1.tar.gz` (SHA-256
`975b862ad640ec38e105bed4db912393a7e111ea87a85deefdd231d73f8df2a6`), recorded
from its private build. The README names the producer test that writes them.
All JSON files matched `SHA256SUMS` before import. The samples show `trust_id`
only on a plain `catalog.get`; the paged, login-page, `plan.prices` and
`quality.grades` replies in routing's tests are written by hand.

| Imported path | SHA-256 |
| --- | --- |
| `fusiform-catalog-trust-v1/catalog-get.json` | `16cc4c9053b370ec231c8d6f6e1cd76e59106d242aafbaf73efc891a6b979678` |
| `fusiform-catalog-trust-v1/first-release-pending-file.json` | `78ea856685e955a29ad6b87fabc952af3ced4a243888297d7136a70e2555be23` |
| `fusiform-catalog-trust-v1/first-release-pending-status.json` | `50b80ed8c3d8420b625f892c1615cf18d4ea96e8099a5c22bd40f4240d555efb` |
| `fusiform-catalog-trust-v1/proof-pending-status.json` | `5a144ba2a17165f5e3db6ad133de566d560765f296ed48252f98668a3528a7cc` |
| `fusiform-catalog-trust-v1/recovered-file.json` | `843cebbe7d6ff97cbc764fa4ff43fcb9f173fdd12e8eef63c76ab2154367a447` |
| `fusiform-catalog-trust-v1/recovered-status.json` | `05d40a2a1b8d86b45a145de9470b8b0c33d03e509f6f5e6053ba903cd3832cb4` |
| `fusiform-catalog-trust-v1/restored-file-after.json` | `086120a0cf8bfc6703c9f09cc2f83dc071c57a287f026e0a29c4b8fd6fb415a8` |
| `fusiform-catalog-trust-v1/restored-file-before.json` | `512d9ec721e24e0555117c1dcd83b607a79dd0d897fe7a971a59a5f895aef3ff` |
| `fusiform-catalog-trust-v1/restored-status.json` | `17abe6ebcac18f48a0aac2ef55839a7988b66c66de8707b0d5b4faeb6ae4c4ec` |
| `fusiform-catalog-trust-v1/upgraded-file.json` | `9301360f48bfe711576dc9e96988a10c913cb96359f6815cbf263ebb6a04d4c1` |
| `fusiform-catalog-trust-v1/upgraded-status.json` | `d3dd936488e008fb4277c71ab84247f603a33737bfdab73095979bfabb50ab29` |
| `fusiform-catalog-trust-v1/verified-file.json` | `512d9ec721e24e0555117c1dcd83b607a79dd0d897fe7a971a59a5f895aef3ff` |
| `fusiform-catalog-trust-v1/verified-status.json` | `80ace11f72d9fa337d029eaf24821f1d1552a5f7ec5b73b20e550296faa09075` |
| `fusiform-catalog-trust-v1/withdrawn-catalog-get.json` | `5131de7c46cee5be6edcb2ddc356e18defbfb614ba2caaf39077a9884d58545a` |
| `fusiform-catalog-trust-v1/withdrawn-file.json` | `37a404b0430b30eda137d7b06878a779caab1f807acac96f12a3fee2a27dc346` |
| `fusiform-catalog-trust-v1/withdrawn-status.json` | `8f3579cb1eef2d4b6883f708b1e704262e40455ecb5a947c5159541ee6978302` |
| `fusiform-catalog-trust-v1/README.md` | `518f7aecdf1e3578e824487f9951cc58881af565ea28126f94858745ca4b02a9` |
| `fusiform-catalog-trust-v1/SHA256SUMS` | `94d42ae23b7e3af7b35f51c4fb949b2408d1cb3b4d749f58e2e19c3746591d1c` |

## Token-relay exact model lists and exclusions

`thalamus-pi-exact-serves-1221-v1/` copies `pi.reply.json`,
`harness-less.reply.json`, and `SHA256SUMS` byte for byte from the supplied
`shared-thalamus-readers/pi-exact-serves-1221-v1/`. The recordings replace the
Pi harness's all-Anthropic declaration with exact model ids. Both originals and
imported copies matched the source manifest; the manifest's SHA-256 is
`e61f3c04ba1faf64d790c356a41200129e3dab2df70df26773c1ff792cb00f50`.

| Imported path | SHA-256 |
| --- | --- |
| `thalamus-pi-exact-serves-1221-v1/pi.reply.json` | `5c32b70587e6116758e8835c55c2c6c5df4ad59d083d1754f43e6cb40d374d5a` |
| `thalamus-pi-exact-serves-1221-v1/harness-less.reply.json` | `88b12f581124d9bebfce64db702562bdfd76f4cbf77da8ce2e67107cae56b8f6` |
| `thalamus-pi-exact-serves-1221-v1/SHA256SUMS` | `e61f3c04ba1faf64d790c356a41200129e3dab2df70df26773c1ff792cb00f50` |

`thalamus-claude-except-serves-1221-v1/` copies the reply, provenance README,
and manifest byte for byte from the supplied
`.cortexkit/internal-docs/contract-ref/claude-except-serves-1221-v1/`. The
sample is based on the harness-less exact-list reply. Its two hand-written
`claude-code` rows match the runner's own unit test: both providers serve all
models except `claude-opus-5-6` and `claude-sonnet-5-6`. The gateway name is
synthetic. Both artifacts matched the source manifest; the manifest's SHA-256
is `dab9f3e0b42685bc82d795433ffcf12e7b5c1a17c6d213ef54884f2e1960c940`.

| Imported path | SHA-256 |
| --- | --- |
| `thalamus-claude-except-serves-1221-v1/harness-less.reply.json` | `5479869a497433e29b0f31bc0ceb39e99ac5cf608ae41312305f57a64a7b73b2` |
| `thalamus-claude-except-serves-1221-v1/README.md` | `7769aecb07d056571afef7f6df4a0dd0ba42c690defe950104ab62d91d682a8e` |
| `thalamus-claude-except-serves-1221-v1/SHA256SUMS` | `dab9f3e0b42685bc82d795433ffcf12e7b5c1a17c6d213ef54884f2e1960c940` |

## Fusiform Fireworks service-level twins

`service-levels-58f75bc4.json` copies the supplied five-case `catalog.get`
capture from Fusiform commit `58f75bc4` byte for byte. Two cases record the
DeepSeek Flash 1214 base model, with the rates for each mode, and its standalone
Spot twin. The other three record ids marked with `model.variant_of`: one sold
as both Flex and Spot, one US-only Spot, and one Spot id without a base.

| Imported path | SHA-256 |
| --- | --- |
| `service-levels-58f75bc4.json` | `5edfdf1819a5100b897e1d34e4a76f10ed7945658ad45d72066072ed15c2fc32` |

## Model Runner's task declarations

`broca-consumer-labels-1222/routing-slot.json` is the `routing/v1` slot of Model
Runner's manifest, copied byte for byte from a capture of its build `de0984fc2`
(22 Dec 2026). It declares `broca.complete` and `broca.classifier` with their
titles and descriptions. It holds no account, model or usage data. SHA-256:
`ef075309d082298ebf6daad9e64245e68a6baa73dd2a17e677cb932e58478fef`.

## Saved resets: Usage Limits' question, answers and `savedResetUse`

`insula-saved-reset-v1/` copies `test-vectors/saved-reset-v1/` byte for byte from
`cortexkit/insula` at commit `e98b96eeeae3054b0242d067c86f813c5199ac13`. The code
that `ck-insula` runs writes these files, and a test there compares them. All ids
are invented. Every copy matched the set's own `SHA256SUMS`.

| Imported path | SHA-256 |
| --- | --- |
| `insula-saved-reset-v1/README.md` | `eb0affb787221a67ce89c99fde692c2acf1e2c3c2097e20cb5fc4b3de16fdf2a` |
| `insula-saved-reset-v1/SHA256SUMS` | `3e14da8299dd648944d0cb4aa2a8df8a82ddf6b3e270d5055cd72c27364e9bad` |
| `insula-saved-reset-v1/answer-none-account_has_room.json` | `0aa8ee17af4608908bc9aa3ce10abfd1b41cf788d6452436c4068b8b259f1a8a` |
| `insula-saved-reset-v1/answer-none-comes_back_soon.json` | `5d764a2bb40a579df254326b5186e1f3b975d21a017e199981c62ca7380a7e78` |
| `insula-saved-reset-v1/answer-none-declined.json` | `d5ffdf2a27d9c6226380087e3d801e187c141ffb7644ec4fecb6c92629bb6c09` |
| `insula-saved-reset-v1/answer-none-failed.json` | `efcefe7325691fbe08639f2d8990549ebbbc43259f6e310fb20ebc2acca77374` |
| `insula-saved-reset-v1/answer-none-in_doubt.json` | `1971a5b98d210f1198a6970ca74cd1b4c7f583113ffd37bb5c913f906f3e0017` |
| `insula-saved-reset-v1/answer-none-no_fitting_reset.json` | `5bd91c689e62a74e58cb2f597e9e7f8ee7b2933b148c23174939342685902a41` |
| `insula-saved-reset-v1/answer-none-reading_unknown.json` | `d402f8c02e44592019e36fd7b8c1418a86f5d732b5c0025ba435a5d088e4914a` |
| `insula-saved-reset-v1/answer-none-recently_used.json` | `e737b8fa6e19264791b6b7b454b2120156d97b32031c6204bf55be6e4ae4524f` |
| `insula-saved-reset-v1/answer-none-reset_time_unknown.json` | `cfb17e1e3c75f0b9861ac769ed259f8d3272a4ccf018732e1a8086b196cc6640` |
| `insula-saved-reset-v1/answer-none-switched_off.json` | `6f5cf44b80df42b7db465c19af31265701a71eee4ca7261638cbcc10b2172c8f` |
| `insula-saved-reset-v1/answer-used-claude.json` | `6cff61faad4092fde4dc703058ebf54554c835c57523e9fb0859938fc555c4dd` |
| `insula-saved-reset-v1/answer-used-codex.json` | `69301c4867b272128cb1a2146ecfbfb314de08b52a497f4071c75860ae83cbf0` |
| `insula-saved-reset-v1/error-forbidden.json` | `156dde648d93665129813eaa486b277d4825f0d80b6f51ae2a221c367d171281` |
| `insula-saved-reset-v1/question-model-windows.json` | `078fa0c89263e7537042607a4bafbfa1348ad578419af4958952f80564bd88d4` |
| `insula-saved-reset-v1/question.json` | `75eb53b008112d5f56fa0fa3b0384ff25130278af2946b78a5004dcf4240c499` |
| `insula-saved-reset-v1/usage-get-by-hand.json` | `ad32cae3f72b9102ed5e533f5712bc9732a25dbe6ee13cda8404cf6446dbdbca` |
| `insula-saved-reset-v1/usage-get-each-its-own.json` | `7319691fd6c540032e58b892f7b11903fba1d9729e35da5db70092f290ebd1c1` |
| `insula-saved-reset-v1/usage-get-without-member.json` | `66e265328e58f690c5f0f6ad7e2d165fd1d1e69d4fb90bc848586c612a1ea737` |

## Model Catalog: search engines, one of them free

`fusiform-search-rows-1224/searxng-free-search.json` is a copy, byte for byte, of the
sample that Model Catalog's owner handed over on 24 December 2026, written by the
real `catalog.get` of the version that first serves a stated price of zero for
SearXNG. It holds seven requests and their replies.

| Imported path | SHA-256 |
| --- | --- |
| `fusiform-search-rows-1224/searxng-free-search.json` | `76654544e2e7e0f26f8e0fe79f09d8750499e36e3eb3ea5c1600c8f661ecfc80` |

## Spending Tracker: a plan's limit is replaced by another one

`astrocyte-replaced-limit-v1/` copies, byte for byte, the sample set
`spend-multiplier-replaced-limit-v1` that the Spending Tracker's owner handed over on
24 December 2026. It comes from the real report and a real NATS server; all figures
and ids are invented. Every copy matched the set's own `SHA256SUMS`.

| Imported path | SHA-256 |
| --- | --- |
| `astrocyte-replaced-limit-v1/README.md` | `8de6d3ef16db0175d9c6120a02934823cee60b65d85539462cce83b49272bb84` |
| `astrocyte-replaced-limit-v1/SHA256SUMS` | `addfd68e9c405e82e5a7449228541adaffd4641eeb69fe16c8366dee4986f837` |
| `astrocyte-replaced-limit-v1/bus-keys.json` | `3809ef615a1c65a37ba126e3d5e37d24a4aa4a70fb9e9234a73690aa6e205a6c` |
| `astrocyte-replaced-limit-v1/kv-put.json` | `57129454fe4acc90a7542c186fc64303def52e8a2488f294c4ec55150e12fabd` |
| `astrocyte-replaced-limit-v1/report-after.json` | `ef44c776d5e93832c309a3443813f6283ec641f679f63f217aed0b9bd701a876` |
| `astrocyte-replaced-limit-v1/report-before.json` | `94273b02c7ea94a43ffb3c4de87eb230ece0ea82bdda95a06b41172f4d1e9d7f` |

## Model Runner: a run that is admitted twice

`broca-second-admission-v1-pretag-2/` is a copy, byte for byte, of the sample set that
Model Runner's owner handed over on 25 December 2026, before its release was tagged.
Model Runner's real executor sent the requests; the replies come from stand-ins, and all
names, keys and ids are invented. Every copy matched the set's own `SHA256SUMS`.

| Imported path | SHA-256 |
| --- | --- |
| `broca-second-admission-v1-pretag-2/README.md` | `b2e38a194c2c229d871b895436f3da4a0bd42461146f827b275755be498a096e` |
| `broca-second-admission-v1-pretag-2/SHA256SUMS` | `70db0dedbc2766fb632ab01e4d54f13258bbe28283d561eed9292d480ce75395` |
| `broca-second-admission-v1-pretag-2/asked-again.routing.jsonl` | `4ba000f24da02efc31546a6046adc9bceee0ea6d11f2a09063edb42f27b56e8b` |
| `broca-second-admission-v1-pretag-2/asked-again.spending.jsonl` | `2665c643a51d5e24f3136e11c25cd7847cfb23384d488502fb3358284bd2396d` |
| `broca-second-admission-v1-pretag-2/asked-again.usage.jsonl` | `11d5bacad7b0165203fe5a4045846cead82959e71e507c8ee2ebf59f82181236` |
| `broca-second-admission-v1-pretag-2/conflict.routing.jsonl` | `e3433ce0336608273ad43dc47c5eaa91cc5590142a54e1c892e1a47b1c780320` |
| `broca-second-admission-v1-pretag-2/conflict.spending.jsonl` | `4f97c7e75f168761b7f30c76dafa6ccb5e67242c2a2ebb71b6e77860bf6bfed3` |
| `broca-second-admission-v1-pretag-2/conflict.usage.jsonl` | `26f9a11b706aa4838ace7e270b58477eea2c710b0d288556a8bdd0683c8fb8c1` |
| `broca-second-admission-v1-pretag-2/moved.routing.jsonl` | `fe57d163e66b5cb16709e7764dfdd9a7d8e7383c1f96b4cc6482d17445ccf858` |
| `broca-second-admission-v1-pretag-2/moved.spending.jsonl` | `1fa235ff722603421061c8677b43be85a85a6e4caf6d16fbc1dd6c6f2973e5b1` |
| `broca-second-admission-v1-pretag-2/moved.usage.jsonl` | `f6130146362ee4d233b9b9ec728e6eaa595049e777cf3aed5baf6ff94d788b08` |
