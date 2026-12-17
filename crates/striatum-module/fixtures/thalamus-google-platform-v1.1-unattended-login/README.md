# Google Platform routing: OpenCode unattended login

This capture keeps the package-directory setup from
`../thalamus-google-platform-v1.1-package-directory/` and adds the launcher’s
production unattended login path. The earlier capture is the no-login control.
Only test fixtures were changed; the npm packages, package names, layout,
request transform, and shipping launcher and runner were not changed.

## Inputs and recorded outcome

OpenCode **2.5.1** (Linux glibc x64), Node **24.21.0**, and the separately
installed `@cortexkit/opencode-claustrum-auth@0.6.0` and
`@cortexkit/opencode-antigravity-auth@3.2.14` npm packages. Only the mixed case
loads Antigravity. Both suites ran on offline Linux with a synthetic vault,
private fixture directories and a loopback probe. The requested model was
`gemini-2.5-flash`.

| Case | Provider | Method | Plugin |
| --- | --- | --- | --- |
| Both | `google-platform` | `claustrum-auth` | `claustrum-auth` |
| Mixed only | `google` | `antigravity-vault` | `antigravity-auth` |

`opencode2.logins.json` compares each requested pair to the launcher’s
`logins-done.json` and reports whether the module indicated degraded sign-in
health. It contains no command output or credential data. The readiness and
native inventory files have the same redacted shape as the no-login control.
The two `*.reply.json` files in each case are the exact response frame bodies
for `role.describe` with `serves: true`, one without a harness binding.

## Observed result

All three requested login operations (one standalone, two mixed) completed,
and neither case had degraded sign-in health. The emitted package-directory
URIs matched active `/api/plugin` source paths. In contrast with the no-login
controls, both `/api/model` and the fleet routing replies now listed models:

- **Standalone:** 16 fleet `google` IDs, exactly those enabled under native
  `google-platform`: 14 plain Gemini IDs and two Gemma IDs.
- **Mixed:** 21 fleet `google` IDs, exactly the standalone 16 plus the five
  `antigravity-*` IDs from native `google`. Plain IDs also present under native
  `google` did not add duplicate entries or expand the fleet list. Neither
  case exposed a separate fleet `google-platform` row, and harness-bound and
  harness-less replies were byte-identical within each case.

The requested `gemini-2.5-flash` was absent from both native inventories;
`gemini-2.5-flash-lite` was present. The original model-specific assertion
therefore timed out in each run, *after* unattended login succeeded. Neither
run reached the send assertion. The captures verify the roster merge, not a
successful inference request. No other model was substituted and no follow-on
host run was made.

See each `opencode2.native-google.json` for the host’s actual model IDs.
Verify the recorded bytes with `sha256sum --check SHA256SUMS`.
