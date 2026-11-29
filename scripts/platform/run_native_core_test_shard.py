#!/usr/bin/env python3
"""Run one serial shard of the original native Core library test selection."""

import argparse
import json
from pathlib import Path
import subprocess


CORE_PACKAGE_DIR = Path("crates/bicdb-core").resolve()
NATIVE_FILTERS = ("distribution_native_host::", "range_image_native::rf3_fixture::")
# The host fixtures account for most of the serial runtime. Split off these
# subtrees instead of assigning the two original filters to separate runners.
HOST_SUBTREES = tuple(
    f"remote_source_tests::{name}::"
    for name in ("hot_policy_tests", "source_export_retirement_tests", "target_final_image_tests")
)
SHARD_FILTERS = (
    HOST_SUBTREES,
    (*NATIVE_FILTERS, *(arg for subtree in HOST_SUBTREES for arg in ("--skip", subtree))),
)


def build_libtest():
    command = [
        "cargo", "test", "-p", "bicdb-core", "--lib", "--locked", "--no-run",
        "--config", 'profile.dev.package."*".opt-level=2',
        "--config", "profile.dev.opt-level=1", "--message-format=json-render-diagnostics",
    ]
    executables = set()
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as process:
        for line in process.stdout:
            item = json.loads(line)
            if (
                item.get("reason") == "compiler-artifact"
                and item.get("profile", {}).get("test")
                and item.get("target", {}).get("name") == "bicdb_core"
                and item.get("executable")
            ):
                executables.add(item["executable"])
        status = process.wait()
    if status:
        raise SystemExit(status)
    if len(executables) != 1:
        raise SystemExit(f"Expected one Core library test executable, got {len(executables)}")
    return executables.pop()


def list_tests(executable, selection):
    output = subprocess.check_output(
        [executable, "--list", "--format", "terse", *selection],
        cwd=CORE_PACKAGE_DIR, text=True
    )
    entries = [line for line in output.splitlines() if line.endswith((": test", ": benchmark"))]
    if len(entries) != len(set(entries)):
        raise SystemExit("Duplicate entries in the Core library test inventory")
    return set(entries)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("shard", type=int, choices=range(len(SHARD_FILTERS)))
    args = parser.parse_args()
    executable = build_libtest()
    original = list_tests(executable, NATIVE_FILTERS)
    first, second = (list_tests(executable, selection) for selection in SHARD_FILTERS)
    missing = original - (first | second)
    extra = (first | second) - original
    overlap = first & second
    if not first or not second or missing or extra or overlap:
        raise SystemExit(
            f"Native Core test partition failed: shard sizes {len(first)}, {len(second)}, "
            f"missing {len(missing)}, extra {len(extra)}, overlap {len(overlap)}"
        )
    print(
        f"Verified the native Core partition: {len(first)} + {len(second)} = {len(original)} tests",
        flush=True,
    )
    raise SystemExit(
        subprocess.call(
            [executable, *SHARD_FILTERS[args.shard], "--test-threads=1"],
            cwd=CORE_PACKAGE_DIR,
        )
    )


if __name__ == "__main__":
    main()
