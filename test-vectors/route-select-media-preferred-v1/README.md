# A voice message when a speech model on the computer comes first

Request and reply pairs of `route.select` with `kind: "transcribe"`, recorded from
the routing handler with invented engines and keys. Voice and Media declares two
engines: `local/qwen3-asr-1.7b`, which runs on the computer, and an online one. Its
`preferred` list names the local one, except in the last pair. No request states a
language, because the local model recognizes it.

| File | The app asks | Answer |
| --- | --- | --- |
| `on-this-computer-first.json` | `remote_allowed`, with a recognizer of its own | the local engine, `local: true`, without `price` |
| `again-without-it.json` | the same once more, with `exclude: ["local/qwen3-asr-1.7b"]`, after that engine refused or failed | the online engine with its price |
| `keep-on-my-devices.json` | `local_only` | the local engine |
| `keep-on-my-devices-nothing-left.json` | `local_only` with the same `exclude` | `no_route` |
| `another-computer-that-prefers-online.json` | `remote_allowed` without `caller_local`, at a computer whose `preferred` list is empty | its online engine, `local: false`; the app ignores it and uses the computer that hosts the chat |

The app submits the job to Voice and Media of the computer that answered, with the
`decision_id` of that answer. The app's own recognizer has no word list. With
`bias: true` it is left out while an engine with one is left.

The test calls the real handler and compares the files and `SHA256SUMS` byte for
byte. To record them on the build server:

```sh
UPDATE_PREFERRED_ENGINE_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(serving_bytes_match_preferred_engine_vectors)'
```
