#!/usr/bin/env bash
# Run the tests in which routing, Usage Limits and the service they run under
# are the real programs, each built from its own repository.
#
#   scripts/real-programs-test.sh [nextest filter]
#
# The other repositories are cloned into a throwaway folder. Choose their
# versions with INSULA_REF, SUBCONSCIOUS_REF and COMMONS_REF: a branch, a tag
# or a commit. Without one, Usage Limits (insula) is the build that is released
# as 0.11.0, and the others are the newest commit of their default branch.
# Use 'test(/^real_daemon_e2e::/)' to run the five daemon tests without Insula.
#
# Needs git, python3, cargo-nextest and, for cloning and building, the
# internet. It takes about 12 minutes on 4 cores, nearly all of it building.
set -euo pipefail

# Usage Limits reads the sign-ins it finds on its computer, on a Mac also those
# in the keychain, which no folder setting can hide. A real sign-in could then
# lose a saved reset to a test, so only a Linux build server may run this.
if [ "$(uname -s)" != Linux ]; then
  echo "real-programs-test: runs only on a Linux build server, not on $(uname -s)" >&2
  exit 2
fi

insula_ref=${INSULA_REF:-3fea84d5f0e57a5127f18b2757ccac453bb58afe}
subconscious_ref=${SUBCONSCIOUS_REF:-HEAD}
commons_ref=${COMMONS_REF:-HEAD}
daemon_only_filter='test(/^real_daemon_e2e::/)'
filter=${1:-'test(/^(real_daemon_e2e|both_modules_e2e)::/)'}

cd "$(dirname "$0")/.."
siblings=$(mktemp -d)
trap 'rm -rf "$siblings"' EXIT

fetch() {
  local name=$1 ref=$2
  git clone --quiet "https://github.com/cortexkit/$name" "$siblings/$name"
  # A branch is found as origin/<branch>, a tag or a commit by itself.
  local commit
  commit=$(git -C "$siblings/$name" rev-parse --verify --quiet "origin/$ref^{commit}") ||
    commit=$(git -C "$siblings/$name" rev-parse --verify "$ref^{commit}")
  git -C "$siblings/$name" checkout --quiet --detach "$commit"
  echo "real-programs-test: $name at $commit ($ref)"
}
if [ "$filter" != "$daemon_only_filter" ]; then
  fetch insula "$insula_ref"
  export AI_PROVIDER_QUOTA_REPO=$siblings/insula
else
  unset AI_PROVIDER_QUOTA_REPO
fi
fetch subconscious "$subconscious_ref"
fetch commons "$commons_ref"

# The tests look for the other repositories beside this folder. The checkout's
# own parent folder may not be writable, so they get one of their own.
mkdir "$siblings/striatum"
export CORTEXKIT_TEST_WORKSPACE_ROOT=$siblings/striatum

# Keep cold sibling builds outside nextest's per-test timeout.
cargo test --locked -p striatum-module --test it real_programs::build_siblings -- \
  --ignored --exact --nocapture
cargo nextest run --locked -p striatum-module --test it --run-ignored only \
  --no-fail-fast --no-capture -E "$filter"
