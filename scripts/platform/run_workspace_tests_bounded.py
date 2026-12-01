#!/usr/bin/env python3
"""Run all selected workspace tests while retaining only dependency artifacts.

Cargo normally links every integration binary before running the first test.
This workspace's runtime dependencies make that exceed a typical runner's disk.
Discover the real Cargo target graph, execute each target, and remove only the
successful target's reported test executable.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess


# Fixtures that start four to six real server processes per test and assert
# the product's real-time request budgets. Several of them at once on one
# runner measure runner contention, not the protocol (the same reason the
# in-process multi-node Core fixtures have their own serial job), so these
# targets run their tests one at a time. Nothing is skipped.
# Run the five-process range-move regression before the other targets. It
# can fail independently of them and had been starting over an hour into CI.
PRIORITY_TARGET = ("bicdb", "native_range_move_five_process")
SERIAL_TARGETS = {
    ("bicdb", "native_metadata_operator_cli"),
    PRIORITY_TARGET,
    ("bicdb", "native_initial_member_restart"),
}

# Keep these package selections separate to balance the long compilations on
# hosted runners without changing Cargo feature resolution for any target.
# New workspace members belong to the remaining shard by default.
SHARD_PACKAGES = {
    "cli": {"bicdb"},
    "engine-consumers": {
        "bicdb-analytics", "bicdb-lua", "bicdb-resp",
        "bicdb-script", "bicdb-wasm", "bicdb-workflow",
    },
    "bench": {"bicdb-bench"},
    "app-runtime": {
        "bicdb-app-host", "bicdb-app-runtime", "bicdb-extension",
        "bicdb-extension-example", "bicdb-website-host-example",
    },
}
REMAINING_SHARD = "remaining"


def workspace_packages(metadata, exclusions, shard):
    members = set(metadata["workspace_members"])
    packages = [
        package for package in metadata["packages"]
        if package["id"] in members and package["name"] not in exclusions
    ]
    if shard is None:
        return packages

    available = {package["name"] for package in packages}
    assigned = set()
    for name, explicit in SHARD_PACKAGES.items():
        missing = explicit - available
        duplicate = assigned & explicit
        if not explicit or missing or duplicate:
            raise ValueError(
                f"Invalid workspace shard {name!r}"
                f" (missing: {sorted(missing)}, duplicate: {sorted(duplicate)})"
            )
        assigned.update(explicit)
    remaining = available - assigned
    if not remaining:
        raise ValueError("The remaining workspace shard is empty")
    selected = remaining if shard == REMAINING_SHARD else SHARD_PACKAGES[shard]
    return [package for package in packages if package["name"] in selected]


def cargo_test_invocations(packages, threads):
    invocations = []
    for package in packages:
        for target in package["targets"]:
            if not target["test"] or "example" in target["kind"]:
                continue
            selection = None
            if "test" in target["kind"]:
                selection = ["--test", target["name"]]
            elif "bin" in target["kind"]:
                selection = ["--bin", target["name"]]
            elif any(kind in target["kind"] for kind in ("lib", "rlib", "proc-macro")):
                selection = ["--lib"]
            if selection is not None:
                # Cargo skips gated targets in the default workspace run.
                # Explicit target discovery must supply their declared features.
                if target.get("required-features"):
                    selection += ["--features", ",".join(target["required-features"])]
                serial = (package["name"], target["name"]) in SERIAL_TARGETS
                invocations.append((package, selection, "1" if serial else threads))
        if any(target.get("doctest") for target in package["targets"]):
            invocations.append((package, ["--doc"], threads))

    def later_target(invocation):
        package, selection, _ = invocation
        package_name, target_name = PRIORITY_TARGET
        return package["name"] != package_name or selection[:2] != ["--test", target_name]

    # The stable sort keeps the original order of every other target.
    invocations.sort(key=later_target)
    for package, selection, target_threads in invocations:
        profile = []
        if (package["name"], selection[1] if selection[:1] == ["--test"] else None) == PRIORITY_TARGET:
            # Optimize the native storage and consensus code that the
            # wall-clock fixture exercises. Keep the SQL build unoptimized
            # so the fixture can link within hosted-runner memory limits.
            profile = [
                "--config", "profile.dev.package.bicdb-core.opt-level=1",
                "--config", "profile.dev.package.bicdb-page.opt-level=1",
            ]
        command = [
            "cargo", "test", "-p", package["name"], *selection, *profile,
            "--locked", "--message-format=json-render-diagnostics",
            "--", f"--test-threads={target_threads}",
        ]
        yield package, command


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--exclude", action="append", default=[])
    parser.add_argument("--shard", choices=(*SHARD_PACKAGES, REMAINING_SHARD))
    parser.add_argument("--keep-going", action="store_true", help="Run later targets after a failure")
    args = parser.parse_args()
    metadata = json.loads(subprocess.check_output(
        ["cargo", "metadata", "--no-deps", "--format-version", "1", "--locked"], text=True
    ))
    try:
        packages = workspace_packages(metadata, args.exclude, args.shard)
    except ValueError as error:
        parser.error(str(error))
    deps = (Path(os.environ.get("CARGO_TARGET_DIR", metadata["target_directory"])) / "debug/deps").resolve()
    threads = os.environ.get("RUST_TEST_THREADS", "4")
    count = 0
    failures = []
    for package, command in cargo_test_invocations(packages, threads):
        print("Running:", " ".join(command), flush=True)
        executables = set()
        process = subprocess.Popen(command, stdout=subprocess.PIPE, text=True)
        for line in process.stdout:
            print(line, end="", flush=True)
            try:
                item = json.loads(line)
            except ValueError:
                continue
            if (isinstance(item, dict) and item.get("reason") == "compiler-artifact"
                and item.get("package_id") == package["id"]
                and item.get("profile", {}).get("test") and item.get("executable")):
                executable = Path(item["executable"]).resolve()
                if executable.parent == deps:
                    executables.add(executable)
        status = process.wait()
        count += 1
        if status:
            if not args.keep_going:
                raise SystemExit(status)
            failures.append((command, status))
            continue
        for executable in executables:
            executable.unlink(missing_ok=True)
    if args.shard and not count:
        raise SystemExit(f"Workspace shard {args.shard!r} selected no Cargo test targets")
    print(f"Completed {count} Cargo test targets across {len(packages)} workspace packages", flush=True)
    if failures:
        for command, status in failures:
            print(f"Failed ({status}): {' '.join(command)}", flush=True)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
