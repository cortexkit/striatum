# OpenCode Go model retirement: Thalamus samples

These are synthetic Rust test captures. They contain no live session, credential,
provider response, or router data. The auth plugin accessors still return `reply.choice`
unchanged. The outer `ask` is for returning unused admissions; only the ID inside
`choice` offers retirement reporting.

| File | What it shows |
| --- | --- |
| `choice.json` | Runner reply for a chosen OpenCode Go admission on a router declaring both `observe_model_retired` and `observe_backoff`. |
| `report.json` | The structured callback body the runner accepts. The inner admission ID and account IDs must match the held offer for that session. |
| `account-observe.json` | The actual `route.account_observe` params recorded by the stand-in router after the runner accepts retirement for the earlier of two choices. No raw text, account or credential ID, replacement, or retry time is forwarded. |
| `declined-unsupported-choice.json` | A Go account is still chosen, with an unchanged `choice`, when the router does not declare both capabilities. |
| `declined-report-baseline-choice.json` | The offered choice for the accepted control and the two declined report examples. |
| `declined-report-baseline.json` | The accepted control callback on that choice. It includes the same extra legacy outcome and free text as the two declined variants; those extras are ignored. |
| `declined-wrong-account-report.json` | Only `account_id` differs from the accepted control. It is not treated as either retirement or a legacy served report. |
| `declined-unstructured-report.json` | Only `provider_code` is removed from the accepted control. Status and free text are insufficient. |
| `declined-report-reply.json` | The runner's ordinary no-choice reply to a declined report. Acceptance is not signaled by a different reply. |

Captured from commit `a7c056443c9e5495629ee5004d94397297154005`. To reproduce on the Linux builder, run:

```sh
THALAMUS_MODEL_RETIREMENT_SAMPLES=1 cargo test --locked -p thalamus-harness-runner model_retirement -- --nocapture
```

The test prints `model-retirement-sample` followed by the filename stem and JSON.
For `account-observe.json`, keep the `params` from that line's outbox operation
envelope. To replay a declined report, start with the choice in
`declined-report-baseline-choice.json`. Try one report per fresh instance of that
offer: sending the accepted control first would consume the report's binding and
mask a difference in the declined variant. Verify the files with `sha256sum -c
SHA256SUMS` from this directory.
