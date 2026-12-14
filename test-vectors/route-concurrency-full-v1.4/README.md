# Concurrency-full and panel-shortfall samples 1.4

These are raw request and reply bodies from the real routing/v1 frame handler,
recorded with synthetic catalog, credential and account data, a fixed clock, and
deterministic decision IDs. No live credentials are used.

This edition keeps the six scenarios in
[`route-concurrency-full-v1`](../route-concurrency-full-v1/README.md), which
remains frozen. The partially filled panel has one successful seat: its
`answer.limits` carries the catalog's 200,000-token context window and
32,000-token output cap, matching the seat's `context_window` and
`max_output_tokens`. The two concurrency rejections still place their
`reset_at_ms` values on the individual causes and in their nested refusal
details.

| Pair | Result |
| --- | --- |
| `select` | The only adequate route is full, so selection refuses with `concurrency_full`. |
| `account-for` | Admission refuses at the account's concurrency cap and names the allocator's reset time. |
| `basal-flow-select` | Basal's declared flow consumer sees a concurrency refusal for the single eligible synthetic route. |
| `panel-all-full` | All three candidates are full; the panel returns zero seats and a `size_reduced` shortfall. |
| `panel-partial` | Two candidates are full; the standing seat includes limits and the shortfall preserves both concurrency causes. |
| `replace-all-full` | Replacement returns `no_candidate` with the concurrency cause and its reset time. |

From the worktree root, verify the recordings against a fresh handler capture:

```sh
cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(=routing_v1::concurrency_samples_tests::handler_samples_regenerate_byte_for_byte)'
```

Set `UPDATE_CONCURRENCY_FULL_V14_SAMPLES=1` on that command to write the raw
bodies and `SHA256SUMS` for this directory only. The manifest covers all twelve
JSON files and this README. Verify it independently with:

```sh
(cd test-vectors/route-concurrency-full-v1.4 && shasum -a 256 -c SHA256SUMS)
```
