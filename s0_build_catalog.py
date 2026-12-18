"""Step 0 -- build the normalized catalog artifact from the EMA source JSON.

Reads the EMA catalog (`{meta, data: [...]}`), computes a `row_hash` for every
row, and writes:

  00_catalog/catalog.jsonl      one row per line, `{"row_hash", ...source fields}`
  00_catalog/catalog.meta.json  reproduction contract + provenance + integrity

The JSONL is the identity spine: a deterministic, byte-reproducible transform of
the source. Re-running on unchanged input yields a byte-identical JSONL. The
sidecar carries a runtime timestamp, so it is NOT byte-stable -- only the JSONL
is the reproducibility anchor.

Usage:
    python s0_build_catalog.py [INPUT_JSON] [-o OUT_DIR]
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path

import pipeline_utils as pu

VERSION = "1.0.0"


def build_catalog(
    input_path: str | Path = pu.DEFAULT_INPUT_JSON,
    out_dir: str | Path = pu.DEFAULT_CATALOG_DIR,
) -> dict:
    """Build the catalog JSONL + meta sidecar. Returns the meta dict.

    Importable by the eventual all-in-one updater -- call this directly rather
    than shelling out.
    """
    input_path = Path(input_path)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    jsonl_path = out_dir / pu.CATALOG_JSONL_NAME
    meta_path = out_dir / pu.CATALOG_META_NAME

    seen_hashes: set[str] = set()
    rows_written = 0

    jsonl_tmp_path = jsonl_path.with_suffix(".jsonl.tmp")
    with open(jsonl_tmp_path, "w", encoding="utf-8") as out:
        for row in pu.iter_catalog_rows(input_path):
            h = pu.row_hash(row)
            seen_hashes.add(h)
            # Hash first, then write the line WITH the hash. The line includes
            # row_hash, so it can never be hashed as-is -- the contract is to
            # drop row_hash and re-hash the remaining fields.
            line = {pu.ROW_HASH_KEY: h, **row}
            out.write(
                json.dumps(line, ensure_ascii=pu.HASH_ENSURE_ASCII) + "\n"
            )
            rows_written += 1
    os.replace(jsonl_tmp_path, jsonl_path)

    # Place the source JSON alongside its distillation so `00_catalog/` is a
    # self-contained, offline-reproducible bundle: anyone can re-run
    # s0_build_catalog.py against the shipped source and regenerate catalog.jsonl.
    # Keep the source's own basename (EMA serves it as
    # documents-output-json-report_en.json) -- don't rename to a fixed alias.
    placed_source_path = out_dir / input_path.name
    same_file = (
        placed_source_path.exists()
        and os.path.samefile(input_path, placed_source_path)
    )
    if not same_file:
        # Copy to a temp name then os.replace, so a crash mid-copy can't leave a
        # truncated source shadowing a good one. copy2 preserves mtime.
        src_tmp_path = placed_source_path.with_suffix(
            placed_source_path.suffix + ".tmp"
        )
        shutil.copy2(input_path, src_tmp_path)
        os.replace(src_tmp_path, placed_source_path)

    source_meta = pu.load_catalog_meta(input_path)

    # Full-file digest of the source JSON: binds meta -> input the same way
    # catalog_jsonl_sha256 binds meta -> output. Hash the ORIGINAL input_path
    # (identical bytes to the placed copy, and avoids ordering games).
    source_sha256 = pu.file_sha256(input_path)

    # Hash the JSONL we just wrote, so the sidecar can prove it describes this
    # exact file (the pair can't silently drift). The JSONL is byte-stable, so
    # this digest is stable too -- unlike the sidecar's own timestamp.
    catalog_jsonl_sha256 = pu.file_sha256(jsonl_path)

    meta = {
        "source_file": input_path.name,
        "source_sha256": source_sha256,
        "source_meta": source_meta,
        "catalog_jsonl_sha256": catalog_jsonl_sha256,
        # Reproduction contract: exactly how row_hash was computed.
        "hash_algorithm": pu.HASH_ALGORITHM,
        "hash_encoding": pu.HASH_ENCODING,
        "hash_length": pu.HASH_LENGTH,
        "hash_input": (
            "json.dumps(row_without_row_hash, ensure_ascii=true), "
            f"then sha256 hex digest truncated to first {pu.HASH_LENGTH} chars"
        ),
        "sort_keys": pu.HASH_SORT_KEYS,
        "ensure_ascii": pu.HASH_ENSURE_ASCII,
        # Generation provenance.
        "generated_by": f"s0_build_catalog.py v{VERSION}",
        "generated_at": datetime.now(timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        ),
        # Integrity counts.
        "rows_written": rows_written,
        "unique_row_hashes": len(seen_hashes),
        "duplicate_row_hash_count": rows_written - len(seen_hashes),
    }

    meta_tmp_path = meta_path.with_suffix(".json.tmp")
    with open(meta_tmp_path, "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2, ensure_ascii=False)
        f.write("\n")
    os.replace(meta_tmp_path, meta_path)

    return meta


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "input_json",
        nargs="?",
        default=pu.DEFAULT_INPUT_JSON,
        help=f"EMA source catalog JSON (default: {pu.DEFAULT_INPUT_JSON})",
    )
    parser.add_argument(
        "-o",
        "--out-dir",
        default=pu.DEFAULT_CATALOG_DIR,
        help=f"output directory (default: {pu.DEFAULT_CATALOG_DIR})",
    )
    args = parser.parse_args()

    meta = build_catalog(args.input_json, args.out_dir)

    print(f"Wrote {meta['rows_written']} rows to "
          f"{Path(args.out_dir) / pu.CATALOG_JSONL_NAME}")
    print(f"  unique row hashes:      {meta['unique_row_hashes']}")
    print(f"  duplicate row hashes:   {meta['duplicate_row_hash_count']}")
    src_total = meta["source_meta"].get("total_records")
    if src_total is not None and src_total != meta["rows_written"]:
        print(f"  WARNING: source total_records={src_total} != "
              f"rows_written={meta['rows_written']}")


if __name__ == "__main__":
    main()
