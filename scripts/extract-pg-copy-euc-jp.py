#!/usr/bin/env python3
"""Repack the two pinned PostgreSQL EUC_JP conversion tables for COPY."""

import argparse
from pathlib import Path
import re
import struct
import subprocess


REVISION = "f5cc81719e6da4cbdb1f797c48b693e91018153a"
SOURCE = "src/backend/utils/mb/Unicode"
DESTINATION = (
    Path(__file__).resolve().parents[1]
    / "crates/bicdb-pgwire/src/copy_euc_jp"
)


def read_stock(checkout, path):
    return subprocess.check_output(
        ["git", "-C", checkout, "show", f"{REVISION}:{path}"]
    )


def pack_map(source):
    source = re.sub(r"/\*.*?\*/", "", source.decode("ascii"), flags=re.S)
    root_text, table_text = re.findall(r"=\s*\{([^}]+)\};", source)
    roots = [int(word, 16) for word in re.findall(r"0x[0-9a-f]+", root_text)]
    values = [int(word, 16) for word in re.findall(r"0x[0-9a-f]+", table_text)]
    (size,) = re.findall(r"_tree_table\[(\d+)\]\s*=", source)
    if len(roots) != 24 or len(values) != int(size):
        raise ValueError("unexpected PostgreSQL radix table")

    # Fixed-size header per input width: u16 root, then four byte-bound pairs.
    # The table values are u32 offsets at intermediate levels and packed
    # output characters at leaves. Both integer fields are little-endian.
    header = bytearray()
    at = 0
    for width in range(1, 5):
        root, *bounds = roots[at : at + 1 + width * 2]
        header.extend(struct.pack("<H8B", root, *bounds, *([0] * (8 - len(bounds)))))
        at += 1 + width * 2
    return header + struct.pack(f"<{len(values)}I", *values)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("postgres_checkout", help="checkout containing REL_18_4")
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    files = {"LICENSE": read_stock(args.postgres_checkout, "COPYRIGHT")}
    for name in ("euc_jp_to_utf8", "utf8_to_euc_jp"):
        files[f"{name}.bin"] = pack_map(
            read_stock(args.postgres_checkout, f"{SOURCE}/{name}.map")
        )
    if not args.check:
        DESTINATION.mkdir(parents=True, exist_ok=True)
    for name, payload in files.items():
        path = DESTINATION / name
        if args.check:
            if path.read_bytes() != payload:
                parser.exit(1, f"{path} does not match the pinned source\n")
        else:
            path.write_bytes(payload)


if __name__ == "__main__":
    main()
