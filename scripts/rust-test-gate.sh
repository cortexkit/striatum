#!/usr/bin/env bash
# Repository source censuses run before the standalone routing suite.
# Arguments go to the test run, e.g. `--partition count:1/2` for half of it.
set -euo pipefail
cd "$(dirname "$0")/.."

cargo fmt --all -- --check

python3 -m unittest scripts/tests/test_cortexkit_layout.py
python3 scripts/cortexkit-layout.py

python3 -m unittest scripts/tests/test_bus_credential_identity.py
python3 scripts/bus-credential-identity.py

python3 -m unittest scripts/tests/test_unreachable_modules.py
python3 scripts/unreachable-modules.py
python3 -m unittest scripts/tests/test_test_binary_fold.py
python3 scripts/test-binary-fold.py
python3 -m unittest scripts/tests/test_rust_include_boundary.py
python3 scripts/rust-include-boundary.py
python3 -m unittest scripts/tests/test_test_scratch.py
python3 scripts/test-scratch.py
python3 -m unittest scripts/tests/test_source_size.py
python3 scripts/source-size.py
python3 -m unittest scripts/tests/test_test_self_exec.py
python3 scripts/test-self-exec.py
python3 scripts/test-dev-binaries.py
python3 -m unittest scripts/tests/test_subc_daemon_env.py
python3 scripts/subc-daemon-env.py
python3 -m unittest scripts/tests/test_write_transactions.py
python3 scripts/write-transactions.py
python3 -m unittest scripts/tests/test_doc_names.py
python3 scripts/doc-names.py
python3 -m unittest scripts/tests/test_compact_store.py
python3 -m unittest scripts/tests/test_release_assets.py
python3 -m unittest scripts/tests/test_release_paths.py

. scripts/test-env.sh

# The tests build with test-support features, which hide code that only
# compiles there. Check the shipped binary as it is built for deploy.
cargo check --locked -p striatum-module --bin ck-striatum
cargo nextest run --locked --lib --bins --tests "$@"
printf 'gate summary: source checks and routing tests passed\n'
