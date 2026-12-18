"""
Project the decision layer into clean markdown.

Reads 03_sections/{row_hash}.json and writes 03p_clean_markdown/{row_hash}.md, where
clean markdown is the concatenation of every block marked keep, regardless of its
parent section decision (tables contribute their readable Markdown content). This
is a one-way projection: 03_sections/ is the source of truth,
03p_clean_markdown/ is a regenerable convenience artifact — never hand-edit it.

This is stage 1, step 2 of 2. Run s3_build_sections.py first.

Pending work is a directory diff: a doc is pending if its sections JSON exists
but its clean markdown does not. No spaCy needed (pure read-JSON + concatenate),
so this is fast and trivially resumable.

Usage:
    python s3p_build_clean_markdown.py             # project all pending docs
    python s3p_build_clean_markdown.py --limit 10  # first 10 pending only (testing)
"""

import argparse
import json
import os
from pathlib import Path

from tqdm import tqdm

from prose_filters import record_to_clean_markdown

INPUT_DIR = Path("03_sections")
OUTPUT_DIR = Path("03p_clean_markdown")


def find_pending() -> list[Path]:
    """Sections JSON files whose clean markdown does not yet exist."""
    done = {p.stem for p in OUTPUT_DIR.glob("*.md")}
    return sorted(p for p in INPUT_DIR.glob("*.json") if p.stem not in done)


def write_markdown(row_hash: str, text: str) -> None:
    """Atomically write 03p_clean_markdown/{row_hash}.md."""
    out_path = OUTPUT_DIR / f"{row_hash}.md"
    tmp_path = out_path.with_suffix(".md.tmp")
    with open(tmp_path, "w", encoding="utf-8") as f:
        f.write(text)
    os.replace(tmp_path, out_path)


def main() -> None:
    parser = argparse.ArgumentParser(description="Project sections records into clean markdown")
    parser.add_argument("--limit", type=int, default=0, help="Process at most N pending docs (0 = all)")
    args = parser.parse_args()

    if not INPUT_DIR.is_dir():
        print(f"ERROR: input dir {INPUT_DIR}/ not found. Run s3_build_sections.py first.")
        return

    OUTPUT_DIR.mkdir(exist_ok=True)

    print("Finding pending docs...")
    todo = find_pending()
    if args.limit > 0:
        todo = todo[: args.limit]
    if not todo:
        print("Nothing to do — all sections already projected to clean markdown.")
        return
    print(f"  {len(todo):,} docs to project")

    n_written = 0
    n_failed = 0
    bar = tqdm(total=len(todo), unit="doc", desc="Projecting")
    try:
        for path in todo:
            try:
                with open(path, encoding="utf-8") as f:
                    record = json.load(f)
                write_markdown(path.stem, record_to_clean_markdown(record))
                n_written += 1
            except Exception as e:  # noqa: BLE001 — one bad record shouldn't halt the run
                n_failed += 1
                tqdm.write(f"  FAIL {path.stem}: {e}")
            bar.update(1)
            bar.set_postfix(written=n_written, failed=n_failed)
    except KeyboardInterrupt:
        bar.close()
        print(f"\nInterrupted. Wrote {n_written:,} files before stopping; rerun to resume.")
        return
    bar.close()

    print(f"\nDone: {n_written:,} clean markdown files written, {n_failed:,} failed.")


if __name__ == "__main__":
    main()
