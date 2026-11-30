#!/usr/bin/env bash
set -euo pipefail

for required in cargo rg sort; do
  command -v "$required" >/dev/null || {
    printf 'required test-discovery command is missing: %s\n' "$required" >&2
    exit 2
  }
done

keep_going=false
if [[ ${1:-} == --keep-going ]]; then
  keep_going=true
  shift
fi
if [[ $# -ne 1 && $# -ne 3 ]]; then
  echo "usage: $0 [--keep-going] <workspace-package> [<zero-based-shard-index> <shard-count>]" >&2
  exit 2
fi

package=$1
shard_index=${2:-0}
shard_count=${3:-1}
if [[ ! $shard_index =~ ^(0|[1-9][0-9]{0,2})$ || ! $shard_count =~ ^[1-9][0-9]{0,2}$ ]] ||
   (( shard_index >= shard_count )); then
  echo "invalid test shard index or count" >&2
  exit 2
fi
test_dir="crates/${package}/tests"
target_root=${CARGO_TARGET_DIR:-target}
deps_dir="${target_root}/debug/deps"
test_threads=${RUST_TEST_THREADS:-4}

if [[ ! -d ${test_dir} ]]; then
  echo "integration-test directory does not exist: ${test_dir}" >&2
  exit 2
fi

# BicDB's SQL crate has more than one hundred statically linked integration
# targets. Asking Cargo to build all of them before running the first test
# exhausts a hosted runner even with debug symbols and incremental artifacts
# disabled. Run the exact same unit/integration targets one at a time and
# remove only the executable that just ran; dependency artifacts remain hot.
prune_test_executable() {
  local target_name=$1
  local executable
  if [[ ! -d ${deps_dir} ]]; then
    return
  fi
  # Other Cargo invocations may remove temporary directories in debug/deps
  # while this suite runs. Glob only this target's artifacts rather than
  # statting every unrelated directory (find can fail on that harmless race).
  for executable in "${deps_dir}/${target_name}-"*; do
    if [[ -f ${executable} && -x ${executable} ]]; then
      rm -f -- "${executable}"
    fi
  done
}

failed_targets=()
run_test_target() {
  local label=$1
  shift
  local status
  if cargo test -p "${package}" "$@" --locked -- --test-threads="${test_threads}"; then
    return 0
  else
    status=$?
  fi
  if [[ $keep_going == false ]]; then
    return "$status"
  fi
  # Every Cargo target uses a separate harness. Preserve its output and
  # failing status while allowing independent targets to finish on this run.
  failed_targets+=("$label (exit $status)")
}

if (( shard_index == 0 )); then
  unit_target=${package//-/_}
  run_test_target 'library' --lib
  prune_test_executable "${unit_target}"

  # `cargo test -p` also runs doctests. Keep that coverage explicit while avoiding
  # the all-integration-target link fan-out that exhausts hosted-runner storage.
  run_test_target 'doctests' --doc
fi

# Capture discovery in the main shell: process substitution would hide a
# failed/missing scanner and report success after silently skipping all tests.
test_paths=$(rg --files "${test_dir}" -g '*.rs' | LC_ALL=C sort)
[[ -n $test_paths ]] || { echo "no integration tests discovered" >&2; exit 2; }
target_index=0
executed_targets=0
while IFS= read -r test_path; do
  relative=${test_path#"${test_dir}/"}
  if [[ ${relative} == */main.rs ]]; then
    test_target=${relative%/main.rs}
    if [[ ${test_target} == */* ]]; then
      continue
    fi
  elif [[ ${relative} == */* ]]; then
    continue
  else
    test_target=${relative%.rs}
  fi
  selected_shard=$((target_index % shard_count))
  if [[ $package == bicdb-sql ]] && (( shard_count == 2 )); then
    # These fixtures took about nine minutes together in hosted CI. Run
    # them on the shard without the SQL library tests and doctests.
    case "$test_target" in
      fts_direct_build|explain_matches_execution) selected_shard=1 ;;
    esac
  fi
  if (( selected_shard == shard_index )); then
    run_test_target "$test_target" --test "$test_target"
    prune_test_executable "${test_target}"
    executed_targets=$((executed_targets + 1))
  fi
  target_index=$((target_index + 1))
done <<< "$test_paths"
if (( executed_targets == 0 )); then
  echo "no integration tests selected for shard ${shard_index}/${shard_count}" >&2
  exit 2
fi
printf 'Shard %s/%s ran %s of %s integration targets\n' \
  "$shard_index" "$shard_count" "$executed_targets" "$target_index"
if (( ${#failed_targets[@]} )); then
  printf 'Failed target: %s\n' "${failed_targets[@]}" >&2
  exit 1
fi
