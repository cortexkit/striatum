# Model preference choices

`choices.json` pairs a local settings request with the routing handler's reply for a synthetic task. Send the task key as `consumer`, not its display title. The list describes configured choices, not current quota or a reservation for a particular request.

Each model has a provider, a model ID and a nonempty `choices` list. `billing` is `subscription` or `per_token`. A model that needs no sign-in omits it. This is not a price quote.

Save `value` exactly as supplied. A choice without `variant` uses the default effort. A choice with `variant: "none"` explicitly turns reasoning off. Not all models offer both. Never construct a value by joining strings: colons and slashes can be part of a model ID. Preserve saved entries absent from the reply until the person edits or removes them.

To regenerate the recording, run `desktop_receives_exact_ladder_values` with `UPDATE_ROUTE_LADDER_CHOICES=1`, then update `SHA256SUMS` and run the test without that variable.
