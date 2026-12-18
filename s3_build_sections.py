"""
Build the decision layer: docling markdown → judged sections.

Reads 02_docling_markdown/{row_hash}.md, runs prose_filters.build_records_batch
(parse → judge 03_sections/blocks → linearize kept tables), and writes one nested
decision record per doc to 03_sections/{row_hash}.json.

This is stage 1, step 1 of 2. It does NOT write clean markdown — that is a
separate projection (s3p_build_clean_markdown.py) over the 03_sections/ records.

Pending work is a directory diff (matches the row_hash identity ethos): a doc is
pending if its docling markdown exists but its sections JSON does not. No
manifests, resumable by construction — Ctrl-C and rerun picks up where it left.

Usage:
    python s3_build_sections.py                    # process all pending docs
    python s3_build_sections.py --limit 10         # first 10 pending only (testing)
    python s3_build_sections.py --batch-size 1000  # larger spaCy batches (default 500)
"""

import argparse
import json
import os
from pathlib import Path

from tqdm import tqdm

from prose_filters import build_records_batch

INPUT_DIR = Path("02_docling_markdown")
OUTPUT_DIR = Path("03_sections")
CATALOG_PATH = Path("00_catalog/catalog.jsonl")
LOG_DIR = Path("logs")


def load_types() -> dict[str, str]:
    """Map row_hash → catalog `type` for the record's type column."""
    types = {}
    with open(CATALOG_PATH, encoding="utf-8") as f:
        for line in f:
            row = json.loads(line)
            types[row["row_hash"]] = row["type"]
    return types


def find_pending() -> list[Path]:
    """Docling md files whose sections JSON does not yet exist."""
    done = {p.stem for p in OUTPUT_DIR.glob("*.json")}
    return sorted(p for p in INPUT_DIR.glob("*.md") if p.stem not in done)


def write_record(row_hash: str, record: dict) -> None:
    """Atomically write 03_sections/{row_hash}.json (pretty, UTF-8)."""
    out_path = OUTPUT_DIR / f"{row_hash}.json"
    tmp_path = out_path.with_suffix(".json.tmp")
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(record, f, indent=2, ensure_ascii=False)
    os.replace(tmp_path, out_path)


def main() -> None:
    parser = argparse.ArgumentParser(description="Build judged sections from docling markdown")
    parser.add_argument("--limit", type=int, default=0, help="Process at most N pending docs (0 = all)")
    parser.add_argument("--batch-size", type=int, default=2000, help="Docs per spaCy batch (default: 2000)")
    args = parser.parse_args()

    if not INPUT_DIR.is_dir():
        print(f"ERROR: input dir {INPUT_DIR}/ not found.")
        print("Did you `mv markdown_docling docling_markdown`?")
        return
    if not CATALOG_PATH.exists():
        print(f"ERROR: {CATALOG_PATH} not found. Run s0_build_catalog.py first.")
        return

    OUTPUT_DIR.mkdir(exist_ok=True)
    LOG_DIR.mkdir(exist_ok=True)

    print("Loading catalog types...")
    types = load_types()

    print("Finding pending docs...")
    todo = find_pending()
    if args.limit > 0:
        todo = todo[: args.limit]
    if not todo:
        print("Nothing to do — all docling docs already sectioned.")
        return
    print(f"  {len(todo):,} docs to process")

    failures = []
    n_written = 0
    bar = tqdm(total=len(todo), unit="doc", desc="Sectioning")
    try:
        for batch_start in range(0, len(todo), args.batch_size):
            batch_files = todo[batch_start : batch_start + args.batch_size]

            texts = {}
            for f in batch_files:
                texts[f.stem] = f.read_text(errors="replace")
            batch_types = {rh: types.get(rh) for rh in texts}

            records, failed_ids = build_records_batch(texts, batch_types)

            for row_hash in failed_ids:
                failures.append({"row_hash": row_hash, "error": "text exceeds spaCy max_length"})

            for row_hash, record in records.items():
                try:
                    write_record(row_hash, record)
                    n_written += 1
                except Exception as e:  # noqa: BLE001 — log + continue, one doc shouldn't halt the run
                    failures.append({"row_hash": row_hash, "error": str(e)})

            bar.update(len(batch_files))
            bar.set_postfix(written=n_written, failed=len(failures))
    except KeyboardInterrupt:
        bar.close()
        print(f"\nInterrupted. Wrote {n_written:,} records before stopping; rerun to resume.")
    else:
        bar.close()

    if failures:
        log_path = LOG_DIR / "sectioning_failed.json"
        with open(log_path, "w", encoding="utf-8") as f:
            json.dump(failures, f, indent=2)
        print(f"  {len(failures):,} failures logged to {log_path}")

    print(f"\nDone: {n_written:,} records written, {len(failures):,} failed.")


if __name__ == "__main__":
    main()
