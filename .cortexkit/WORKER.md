# Worker guide

Standing rules for workers in the routing repository. Your brief can override any of them; where it doesn't, these apply without asking. "Your head" below is the agent that launched you: it answers your questions, reviews your delivery, and merges it.

Run every command from the worktree root. Run one cargo command at a time, never several in parallel: they fight over the same target directory lock.

## Building and testing

- **Builds and tests run on remote Linux build servers,** through the `runon` parameter of your bash tool (it names the server and the CPUs and memory the job reserves). Use `runon: "linux,4c,12gb"` with `CARGO_BUILD_JOBS=3` for `cargo check` and focused tests, with a timeout of one hour or less: building the test binary needs more than 8 GB. Larger jobs wait much longer. Add `--locked` to cargo commands.
- **Build-server time is scarce, so test only what you changed:** one filtered run, no whole suite, no repeat run "to be sure", and no second run of a red test without a change. Run `cargo check` first if you aren't sure that it compiles. The head runs the full gate (`linux,8c,14gb`) once for everything together.
- **Focused tests:** filter by name, for example `. scripts/test-env.sh && cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(/account_selection::/)'`. Always source `scripts/test-env.sh` first, also before `cargo check` and `clippy`: the tests then run two to three times faster, and SQLite isn't built twice. A filtered run that takes more than about 15 minutes means the filter is too broad.
- **Full gate:** `scripts/rust-test-gate.sh`. It passed when it prints `gate summary: source checks and routing tests passed` and an `N tests run: N passed` line with no failures. Run it on your committed tree when your brief asks for it, and quote both lines in your report.
- **Never compile on this computer:** no `cargo check`, `clippy`, `test` or `build` without `runon`. A person works on it, and compilers slow it down until it can't be used. If the servers are full, wait or continue with other work.
- **Remote jobs can't change tracked files.** Run `cargo fmt --all` locally in your worktree; it doesn't compile anything. Regenerate samples and goldens in a remote job that names each changed file in `return_paths`.

## Proving a change

- **A bug fix or behavior change needs a test that fails without it.** Prove it: temporarily restore the old source, run the test and record the red output, then restore your source byte for byte. Keep that output in your report.
- **A performance change** needs a counter or structural check, not a timing assertion. Measure speed with paired runs in one build job, alternating old and new.

## Existing expectations

These changes to existing tests are pre-approved:
- regenerating a recorded sample, golden file or pinned value (a stored digest or byte count a test compares against) whose bytes come out identical;
- pointing a check at a renamed or replaced table while still comparing every field, with every expected value unchanged.

Any other change to an existing expected value, fixture or assertion comes to your head first, with the old line, the new line and the reason. Never raise a timeout, loosen an assertion, mark a test ignored, shrink a test's inputs, or weaken a gate check. A test that times out or flakes is diagnosed to its cause.

## Code rules

- **File size:** hand-written source files stay under 5,000 lines. The files already over it are listed in `scripts/source-size.allow` and may not grow; put new code in a new module. Only the standard `@generated` marker exempts a file.
- **Store writes** open their transaction through the helpers in `crates/striatum-store/src/transactions.rs`, which take SQLite's write lock up front. `scripts/write-transactions.py`, run by the gate, rejects any other transaction opening, because a transaction that reads first and writes later can fail when another writer gets in between.
- **Migrations** take the next free number in `crates/striatum-store/migrations`. Never edit a migration that has been applied; write a new one. Your head rehearses migrations on a copy of the live store.
- **Settings schema:** regenerate it with `ck-striatum --print-config-schema`; never edit it by hand.
- **Tests** take temporary paths from `cortexkit-test-support` and never touch the live store or `$HOME`. When live data is needed, use a read-only export supplied by the repository maintainers.
- **Test data uses invented names.** This repository is public. Never copy a login name, account id, email, person's name, home folder or chat key from a live fault, log or store into code, tests, samples or commit messages, even when it looks random. Use names such as `oauth:anthropic:second`, addresses at `example.com` and ids such as `00000000-0000-4000-8000-000000000001`.
- **Test file names** end in `_tests.rs` (or are `tests.rs`). The gate's scan for hard-coded provider names in source skips only those names, so a test module with any other name fails `every_scanned_file_is_read_except_test_modules`.
- **Account request handling** (`route.account_for`, runner observations and releases) reads only in-memory account state. The admission SQL read census fails any database read on those paths.
- **Database writes** go through existing writer entry points. The whole-writer census test drives randomized request sequences through the real handlers, and fails any writer path those sequences never reach. Never weaken either census to pass it.
- **Comments** explain why the code is the way it is, for an engineer with none of your context. Never cite task ids, audit finding numbers or plan labels.

## Delivery

- Commit your code on your task branch. Never `git push`; your head merges and pushes.
