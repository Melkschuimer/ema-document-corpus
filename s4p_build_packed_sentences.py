"""
Pack retained rows from per-doc candidate audits into one flat sentences.parquet.

The per-doc 04_sentences/{row_hash}.parquet layer is the candidate-level audit
artifact (see s4_build_sentences.py). This stage filters retained candidates and
compacts the 16 consumer columns into one
04p_sentences_packed/sentences.parquet. It is a one-way projection:
04_sentences/ is the source of truth, and the packed file is regenerable. Never
hand-edit the packed file.

Why pack: 68k tiny files is the classic parquet "small-files problem" (per-file
footer/dictionary/stats overhead dominates, and a corpus query must crack 68k
footers). Packing eliminates the per-file overhead and shares dictionary encoding
across the whole corpus — measured ~32% smaller — and gives consumers one file to
fetch and query (column projection + predicate pushdown work out of the box; e.g.
DuckDB reads it directly).

Memory-safe: streams per-doc tables through a single ParquetWriter, flushing large
row groups as it goes — the corpus is never fully materialized in RAM.

Staleness: rebuilds only when the packed file is missing or out of date. "Out of
date" = the source filenames or count changed, or any per-doc parquet is newer
than the packed file (an update rewrote it). State is recorded in a meta sidecar.

Usage:
    uv run python s4p_build_packed_sentences.py            # pack if stale, else skip
    uv run python s4p_build_packed_sentences.py --force    # always repack
    uv run python s4p_build_packed_sentences.py --check     # report staleness only
"""

import argparse
import hashlib
import json
import os
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from tqdm import tqdm

from pipeline_utils import ROW_HASH_KEY, file_sha256

SOURCE_DIR = Path("04_sentences")
CATALOG_PATH = Path("00_catalog/catalog.jsonl")
OUTPUT_DIR = Path("04p_sentences_packed")
OUTPUT_PATH = OUTPUT_DIR / "sentences.parquet"
META_PATH = OUTPUT_DIR / "sentences_packed.meta.json"

# Buffer this many rows before writing a row group (memory vs row-group size).
FLUSH_ROWS = 500_000
# Cap any single written row group (keeps row groups splittable for readers).
ROW_GROUP_SIZE = 1_000_000

_DICT_STR = pa.dictionary(pa.int32(), pa.string())
PACKED_SCHEMA = pa.schema([
    ("row_hash", _DICT_STR),
    ("type", _DICT_STR),
    ("name", _DICT_STR),
    ("first_published_date", _DICT_STR),
    ("section_header", _DICT_STR),
    ("section_order", pa.int32()),
    ("block_index", pa.int32()),
    ("table_cell_index", pa.int32()),
    ("sent_index", pa.int32()),
    ("text", pa.string()),
    ("prev_sent", pa.string()),
    ("next_sent", pa.string()),
    ("is_table", pa.bool_()),
    ("n_words", pa.int32()),
    ("text_hash", pa.string()),
    ("context_hash", pa.string()),
])
PACKED_COLUMNS = PACKED_SCHEMA.names
AUDIT_COLUMNS = {
    "candidate_index", "keep", "decision_reason", "rejoined_from"
}


def load_catalog_hashes() -> set:
    """Row hashes referenced by the current catalog (the redownload/identity key)."""
    hashes = set()
    with open(CATALOG_PATH, encoding="utf-8") as f:
        for line in f:
            hashes.add(json.loads(line)[ROW_HASH_KEY])
    return hashes


def find_sources() -> list:
    """Per-doc sentence parquets that the CURRENT catalog still references, sorted.

    Restricting to catalog row_hashes makes the packed file a faithful projection
    of the current catalog: orphan parquets (left over after a catalog rollback or
    update, whose stem is no longer referenced) are silently excluded from packing.
    """
    catalog_hashes = load_catalog_hashes()
    return sorted(p for p in SOURCE_DIR.glob("*.parquet")
                  if p.stem in catalog_hashes)


def _newest_mtime(paths) -> float:
    return max((p.stat().st_mtime for p in paths), default=0.0)


def _source_filenames_sha256(sources: list) -> str:
    names = json.dumps(sorted(p.name for p in sources)).encode("utf-8")
    return hashlib.sha256(names).hexdigest()


def is_stale(sources: list) -> tuple:
    """Return (stale: bool, reason: str). Cheap — only stats files + reads meta."""
    if not sources:
        return False, "no source parquets to pack"
    if not OUTPUT_PATH.exists():
        return True, "packed file does not exist"
    if not META_PATH.exists():
        return True, "meta sidecar missing"
    try:
        with open(META_PATH, encoding="utf-8") as f:
            meta = json.load(f)
    except Exception:  # noqa: BLE001 — unreadable meta -> rebuild
        return True, "meta sidecar unreadable"
    if meta.get("source_count") != len(sources):
        return True, (f"source count changed "
                      f"({meta.get('source_count')} -> {len(sources)})")
    if meta.get("source_filenames_sha256") != _source_filenames_sha256(sources):
        return True, "source filenames changed or digest missing"
    if _newest_mtime(sources) > OUTPUT_PATH.stat().st_mtime:
        return True, "a source parquet is newer than the packed file"
    recorded = meta.get("sentences_parquet_sha256")
    if recorded:
        actual = file_sha256(OUTPUT_PATH)
        if actual != recorded:
            return True, "packed file sha256 does not match the meta sidecar"
    return False, "up to date"


def pack(sources: list) -> int:
    """Stream retained rows into the packed schema. Return rows written.

    Every source must use the candidate-audit schema. Legacy or mixed inputs fail
    with a rebuild-required error instead of producing a partial packed dataset.
    Atomic: writes *.tmp then os.replace.
    """
    OUTPUT_DIR.mkdir(exist_ok=True)
    tmp_path = OUTPUT_PATH.with_suffix(".parquet.tmp")
    writer = pq.ParquetWriter(tmp_path, PACKED_SCHEMA, compression="zstd")
    buf, buf_rows, total = [], 0, 0

    def flush():
        nonlocal buf, buf_rows, total
        if not buf:
            return
        combined = pa.concat_tables(buf)
        writer.write_table(combined, row_group_size=ROW_GROUP_SIZE)
        total += buf_rows
        buf, buf_rows = [], 0

    bar = tqdm(total=len(sources), unit="doc", desc="Packing")
    try:
        for p in sources:
            parquet = pq.ParquetFile(p)
            missing = (
                set(PACKED_COLUMNS) | AUDIT_COLUMNS
            ) - set(parquet.schema_arrow.names)
            if missing:
                names = ", ".join(sorted(missing))
                raise ValueError(
                    f"{p} uses a legacy or incomplete Level 4 schema "
                    f"(missing: {names}); rebuild 04_sentences before packing"
                )
            if parquet.schema_arrow.field("keep").type != pa.bool_():
                raise ValueError(
                    f"{p} has a non-boolean keep column; "
                    "rebuild 04_sentences before packing"
                )

            table = parquet.read(columns=[*PACKED_COLUMNS, "keep"])
            retained = table.filter(table["keep"]).select(PACKED_COLUMNS)
            if not retained.schema.equals(PACKED_SCHEMA):
                raise ValueError(
                    f"{p} does not match the Level 4 sentence column types; "
                    "rebuild 04_sentences before packing"
                )
            if retained.num_rows:
                buf.append(retained)
                buf_rows += retained.num_rows
            if buf_rows >= FLUSH_ROWS:
                flush()
            bar.update(1)
        flush()
        writer.close()
        writer = None
        os.replace(tmp_path, OUTPUT_PATH)
    except BaseException:
        if writer is not None:
            try:
                writer.close()
            except Exception:
                pass
        tmp_path.unlink(missing_ok=True)
        raise
    finally:
        bar.close()

    # Bind the sidecar to the exact packed file it describes (mirrors the
    # catalog_jsonl_sha256 binding in catalog.meta.json): full sha256 of the
    # final bytes, computed after the atomic replace.
    packed_sha256 = file_sha256(OUTPUT_PATH)

    with open(META_PATH, "w", encoding="utf-8") as f:
        json.dump({
            "output": OUTPUT_PATH.name,
            "sentences_parquet_sha256": packed_sha256,
            "source_dir": str(SOURCE_DIR),
            "source_count": len(sources),
            "source_filenames_sha256": _source_filenames_sha256(sources),
            "source_newest_mtime": _newest_mtime(sources),
            "rows": total,
        }, f, indent=2)

    return total


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Pack retained Level 4 candidates into one sentence file")
    parser.add_argument("--force", action="store_true",
                        help="Repack even if the packed file is up to date")
    parser.add_argument("--check", action="store_true",
                        help="Report staleness and exit without packing")
    args = parser.parse_args()

    if not SOURCE_DIR.is_dir():
        print(f"ERROR: source dir {SOURCE_DIR}/ not found. Run s4_build_sentences.py first.")
        return
    if not CATALOG_PATH.exists():
        print(f"ERROR: {CATALOG_PATH} not found. Run s0_build_catalog.py first.")
        return

    sources = find_sources()
    stale, reason = is_stale(sources)

    if args.check:
        print(f"{len(sources):,} source parquets; "
              f"{'STALE' if stale else 'up to date'} ({reason})")
        return

    if not sources:
        print("Nothing to pack — no sentence parquets in 04_sentences/.")
        return

    if not stale and not args.force:
        print(f"Packed file is up to date ({reason}). Use --force to repack.")
        return

    print(f"Packing {len(sources):,} per-doc parquets "
          f"({'forced' if args.force and not stale else reason})...")
    rows = pack(sources)
    size_mb = OUTPUT_PATH.stat().st_size / 1e6
    print(f"\nDone: {rows:,} sentences -> {OUTPUT_PATH} ({size_mb:,.1f} MB)")


if __name__ == "__main__":
    main()
