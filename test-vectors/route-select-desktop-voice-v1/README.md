# Desktop voice message `route.select` samples v1

These are deterministic fixtures captured through the real module frame
dispatcher. Each JSON file wraps the original request and reply body bytes as
`{"request":...,"reply":...}`, without reserializing either body. The clock is
`1750000000000` ms and replay inputs fix decision IDs. `SHA256SUMS` covers the five
JSON files in filename order; the test also checks exact directory membership.

## Inputs and outcomes

All requests use consumer `colliculus.voice_message`, owned by `colliculus` with
selectors `callosum` and `operator_app:alfonso-desktop`, and kind `transcribe`.
The daemon's `operator_app` stamp (`app: "alfonso-desktop"`, `pid: 1` in the fixture)
arrives on `route.bind`, not in the request body. The principal remains `direct`.
The requests in `desktop-local-wins.json` and `desktop-unstamped.json` are
byte-identical; only the bind differs.

| File | Bind stamped | Privacy | Input bytes | Winning engine / reply |
| --- | --- | --- | ---: | --- |
| `desktop-local-wins.json` | Yes | `local_only` | 19,200,000 | `apple/mac-transcriber`: `caller_local: true`, `index: 0`, no module or price. |
| `desktop-remote-small.json` | Yes | `remote_allowed` | 1,000,000 | `google/gemini-4-hydrogen`, the cheapest eligible remote engine. |
| `desktop-remote-large.json` | Yes | `remote_allowed` | 19,200,000 | `openai-platform/gpt-transcribe`; the input exceeds Hydrogen's byte limit. |
| `desktop-too-large.json` | Yes | `remote_allowed` | 80,000,000 | `no_route`: the input exceeds every remote byte limit. |
| `desktop-unstamped.json` | No | `local_only` | 19,200,000 | `consumer_not_owned`: the route does not match either selector. |

The local-only requests specify `duration_ms: 600000`, `format: "audio/wav"`,
and `language: "en-US"`. They offer the local Apple engine with WAV and `en-US`
support, a 50,000,000-byte limit and a 3,600,000-ms limit. The remote requests
specify only the input byte count and offer no caller-local engine.

## Remote engine fixture

The remote limits are those exercised by
`transcribe_input_bytes_enforces_live_colliculus_limits`. The engine grades and
prices are synthetic, not measurements or production billing rates. The three
remote engines have equal grades, so the cheapest eligible engine wins.

| Remote engine | Max input bytes | Max duration (ms) | Fixture rate (USD per second) |
| --- | ---: | ---: | ---: |
| `google/gemini-4-hydrogen` | 14,680,064 | 3,600,000 | 1 |
| `openai-platform/gpt-transcribe` | 26,214,400 | 1,500,000 | 2 |
| `google/gemini-3.5-transcribe` | 73,400,320 | 3,600,000 | 3 |

## Regeneration and verification

Run from the repository root with the repository's Rust toolchain and nextest:

```sh
UPDATE_DESKTOP_VOICE_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(=routing_v1::engines_tests::media::desktop_voice::serving_bytes_match_desktop_voice_vectors)'
cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(=routing_v1::engines_tests::media::desktop_voice::serving_bytes_match_desktop_voice_vectors)'
(cd test-vectors/route-select-desktop-voice-v1 && sha256sum -c SHA256SUMS)
```

Only the explicit update environment variable writes the sample set. The ordinary
test recaptures the five pairs and checks their outcomes, bytes and checksums.
