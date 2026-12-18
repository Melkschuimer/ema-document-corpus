"""Remove the original files of withheld document types from a release copy.

The public release leaves the document types in
`pipeline_utils.WITHHELD_RAW_TYPES` out of Level 1. This script reads the
catalog, finds the raw files of those types in a COPY of `01_raw_files`, and
deletes them there. Users can fetch them back from EMA with
`update_dataset.py --fetch-missing-raw`.

Run it on the release copy, never on the working dataset: it refuses to touch
this repository's own `01_raw_files`. If the release copy was made with hard
links, deleting a file there only removes that link; the original stays.

Files that are not in the catalog are reported and left alone.

Usage:
    python withhold_raw_files.py RELEASE/01_raw_files            # dry run: report only
    python withhold_raw_files.py RELEASE/01_raw_files --apply    # delete
    python withhold_raw_files.py RAW_DIR --catalog PATH/catalog.jsonl
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

from pipeline_utils import (
    CATALOG_JSONL_NAME,
    DEFAULT_CATALOG_DIR,
    ROW_HASH_KEY,
    WITHHELD_RAW_TYPES,
)

REPO_DIR = Path(__file__).resolve().parent
REPO_RAW_DIR = REPO_DIR / "01_raw_files"
DEFAULT_CATALOG = REPO_DIR / DEFAULT_CATALOG_DIR / CATALOG_JSONL_NAME


def load_types(catalog: Path) -> dict[str, str]:
    """Map row_hash -> document type. Duplicate rows share a hash and a type."""
    types: dict[str, str] = {}
    with open(catalog, encoding="utf-8") as f:
        for line in f:
            row = json.loads(line)
            types[row[ROW_HASH_KEY]] = row["type"]
    return types


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("raw_dir", type=Path, help="the release copy of 01_raw_files")
    parser.add_argument("--catalog", type=Path, default=DEFAULT_CATALOG,
                        help=f"catalog.jsonl (default: {DEFAULT_CATALOG})")
    parser.add_argument("--apply", action="store_true",
                        help="delete the files (default: dry run, report only)")
    args = parser.parse_args()

    raw_dir = args.raw_dir.resolve()
    if not raw_dir.is_dir():
        sys.exit(f"Not a directory: {raw_dir}")
    if REPO_RAW_DIR.exists() and raw_dir.samefile(REPO_RAW_DIR):
        sys.exit("Refusing to run on the working dataset's 01_raw_files; "
                 "point it at the release copy.")

    types = load_types(args.catalog)
    known_types = set(types.values())
    absent = sorted(WITHHELD_RAW_TYPES - known_types)
    if absent:
        print(f"Warning: withheld type(s) not in the catalog: {', '.join(absent)}")

    withhold: list[Path] = []
    not_in_catalog: list[Path] = []
    n_files = 0
    for path in sorted(raw_dir.iterdir()):
        if not path.is_file() or path.name.startswith("."):
            continue
        n_files += 1
        doc_type = types.get(path.stem)
        if doc_type is None:
            not_in_catalog.append(path)
        elif doc_type in WITHHELD_RAW_TYPES:
            withhold.append(path)

    count: Counter[str] = Counter()
    size: Counter[str] = Counter()
    for path in withhold:
        t = types[path.stem]
        count[t] += 1
        size[t] += path.stat().st_size

    withheld_hashes = sum(1 for t in types.values() if t in WITHHELD_RAW_TYPES)
    print(f"Catalog: {args.catalog} ({len(types):,} unique documents, "
          f"{withheld_hashes:,} of a withheld type)")
    print(f"Raw dir: {raw_dir} ({n_files:,} files)\n")
    print(f"{'type':<26}{'files':>8}{'GB':>9}")
    for t in sorted(WITHHELD_RAW_TYPES, key=lambda t: -count[t]):
        print(f"{t:<26}{count[t]:>8,}{size[t] / 1e9:>9.2f}")
    print(f"{'total':<26}{sum(count.values()):>8,}{sum(size.values()) / 1e9:>9.2f}")
    if not_in_catalog:
        print(f"\n{len(not_in_catalog):,} file(s) not in the catalog, left alone "
              f"(e.g. {not_in_catalog[0].name})")

    if not args.apply:
        print("\nDry run: nothing deleted. Add --apply to delete.")
        return 0
    for path in withhold:
        path.unlink()
    print(f"\nDeleted {len(withhold):,} file(s); {n_files - len(withhold):,} remain.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
