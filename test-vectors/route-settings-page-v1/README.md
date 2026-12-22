# AI Model Routing settings page samples

Each object in `page.json`, `refusals.json` and `simulate.json` contains a
request and the corresponding reply from the real management frame handler.
The clock, catalog, task declarations, quota and login identities are invented
fixture data. The selections and settings edits are not mocked.

`paid-choice.json` holds the same for a computer whose only login is a key with a price per use: the open question, both answers, a second key after a saved yes, and the refused `route.select`.

Regenerate the vectors and their checksums with:

```sh
UPDATE_ROUTE_SETTINGS_PAGE_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(settings_page_frames_match_the_desktop_samples)'
```

Run the same test without the variable to check the recording. The page omits
`changes` when its returned edits are empty. Send `base` and `edits` back
unchanged when applying another click, sending a suggestion or simulating.
