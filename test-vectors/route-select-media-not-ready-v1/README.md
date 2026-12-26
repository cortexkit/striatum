# A voice message while routing doesn't know the media keys yet

Three request/reply pairs of `route.select` with `kind: "transcribe"`, recorded from
the routing handler with an invented engine and key. Each reply is the body of an
Error with the code `routing_not_ready`:

- `no-list-yet.json`: routing has just started and hasn't read the vault's list.
- `list-from-before-a-sleep.json`: the last list is eight hours old, because the
  computer slept. Routing asked the vault anew and got no answer within two seconds.
- `vault-unreachable.json`: the last read of the list failed.

`detail` holds `retryable: true` and `retry_after_ms`. An app asks again after that
time, a few times, before it tells the person. `no_route` is the other answer: no
engine and key fit, and asking again changes nothing.

The test calls the real handler and compares the files and `SHA256SUMS` byte for
byte. To record them on the build server:

```sh
UPDATE_ROUTE_SELECT_MEDIA_NOT_READY_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(serving_bytes_match_media_not_ready_vectors)'
```
