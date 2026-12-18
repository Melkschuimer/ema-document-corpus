"""
Build the sentence layer: judged sections -> per-doc sentence parquet.

Reads 03_sections/{row_hash}.json (judged decision records), segments kept
prose/list/table content with spaCy senter, and writes every final post-rejoin
candidate to one 04_sentences/{row_hash}.parquet per doc. Each candidate carries
its keep/drop decision, first decision reason, structural coordinates, and rejoin
provenance; retained rows also carry within-section prev/next context. Every
candidate carries a text_hash and retained ones a context_hash (content hashes,
defined in pipeline_utils.py).

This is stage 2. Run s3_build_sections.py first (it produces 03_sections/).

Pending work is a directory diff (matches the row_hash identity ethos): a doc is
pending if its sections JSON exists but its sentences parquet does not. No
manifests, resumable by construction — Ctrl-C and rerun picks up where it left.

The segmentation logic (gate, list rule, page-break rejoin, leading-PUA strip)
lives in sentence_filters.py. See script_workflows/s4_build_sentences.md for the
stage workflow.

Deferred for v1 (documented decisions, not bugs):
  - Dedup: repeated boilerplate sentences ('Has adopted this decision:') ship as
    duplicates across docs. Revisit only if a consumer complains.
  - Abbreviation guard for senter's `Fig. | 3` false-split — acceptable for v1.

build_parquets() is the reusable core: the eventual all-in-one updater imports it
to process individual or sets of section-JSON paths, sharing one nlp + catalog.

Usage:
    uv run python s4_build_sentences.py                    # all pending docs
    uv run python s4_build_sentences.py --limit 10         # first 10 pending (testing)
    uv run python s4_build_sentences.py --batch-size 1000  # spaCy batch (default 2000)
"""

import argparse
import json
import os
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from tqdm import tqdm

from pipeline_utils import context_hash, text_hash
from sentence_filters import (
    build_doc_rows,
    load_nlp,
    segment_texts_batch,
    _sents,
)

INPUT_DIR = Path("03_sections")
OUTPUT_DIR = Path("04_sentences")
CATALOG_PATH = Path("00_catalog/catalog.jsonl")
LOG_DIR = Path("logs")

# Parquet schema. Cheap, repeated columns are dictionary-encoded. Coordinate ints
# are int32; sent_index, context and context_hash are null on rejected candidates.
_DICT_STR = pa.dictionary(pa.int32(), pa.string())
SCHEMA = pa.schema([
    ("row_hash", _DICT_STR),
    ("type", _DICT_STR),
    ("name", _DICT_STR),
    ("first_published_date", _DICT_STR),
    ("section_header", _DICT_STR),
    ("section_order", pa.int32()),
    ("block_index", pa.int32()),
    ("table_cell_index", pa.int32()),
    ("candidate_index", pa.int32()),
    ("sent_index", pa.int32()),
    ("text", pa.string()),
    ("prev_sent", pa.string()),
    ("next_sent", pa.string()),
    ("is_table", pa.bool_()),
    ("n_words", pa.int32()),
    ("text_hash", pa.string()),
    ("context_hash", pa.string()),
    ("keep", pa.bool_()),
    ("decision_reason", _DICT_STR),
    ("rejoined_from", pa.list_(pa.string())),
])


def sentence_hashes(texts, prev_sents, next_sents, keeps) -> dict:
    """The two content-hash columns (definitions in pipeline_utils).

    Every candidate gets a text_hash. context_hash covers retained candidates
    only: rejected candidates have no context, so theirs stays null.
    """
    return {
        "text_hash": [text_hash(t) for t in texts],
        "context_hash": [
            context_hash(p, t, n) if k else None
            for p, t, n, k in zip(prev_sents, texts, next_sents, keeps)
        ],
    }


def load_catalog() -> dict:
    """Map row_hash -> {name, type, first_published_date} for denormalization.

    Extends build_sections.load_types to the subset of catalog fields denormalized
    into the parquet (decided with the user: title + publish date, beyond type).
    """
    catalog = {}
    with open(CATALOG_PATH, encoding="utf-8") as f:
        for line in f:
            row = json.loads(line)
            catalog[row["row_hash"]] = {
                "name": row.get("name"),
                "type": row.get("type"),
                "first_published_date": row.get("first_published_date"),
            }
    return catalog


def find_pending() -> list:
    """Sections JSON files whose sentences parquet does not yet exist."""
    done = {p.stem for p in OUTPUT_DIR.glob("*.parquet")}
    return sorted(p for p in INPUT_DIR.glob("*.json") if p.stem not in done)


def write_parquet(row_hash: str, rows: list, meta: dict) -> None:
    """Atomically write 04_sentences/{row_hash}.parquet.

    Stamps catalog/identity columns (constant per doc) onto every row. Documents
    with no candidates still get an empty schema-correct parquet.
    """
    name = (meta or {}).get("name")
    typ = (meta or {}).get("type")
    fpd = (meta or {}).get("first_published_date")
    cols = {
        "row_hash": [row_hash] * len(rows),
        "type": [typ] * len(rows),
        "name": [name] * len(rows),
        "first_published_date": [fpd] * len(rows),
    }
    cols.update(sentence_hashes(
        [r["text"] for r in rows],
        [r["prev_sent"] for r in rows],
        [r["next_sent"] for r in rows],
        [r["keep"] for r in rows],
    ))
    for column in SCHEMA.names:
        if column not in cols:
            cols[column] = [r[column] for r in rows]
    table = pa.table(cols, schema=SCHEMA)
    out_path = OUTPUT_DIR / f"{row_hash}.parquet"
    tmp_path = out_path.with_suffix(".parquet.tmp")
    pq.write_table(table, tmp_path, compression="zstd")
    os.replace(tmp_path, out_path)


def build_parquets(paths, nlp, catalog, batch_size=2000):
    """Reusable core: segment a list of section-JSON paths into per-doc parquets.

    Batches `paths` in groups of batch_size: load each record, collect ALL kept
    block-texts across the batch, run one segment_texts_batch (single nlp.pipe),
    then per-doc build_doc_rows (cache-backed segment, live fallback for rejoined
    strings) + write_parquet. Per-doc output is safe — within-section prev/next
    never crosses docs.

    This is the entry point for the all-in-one updater: pass any list of paths,
    share one nlp + catalog. It is a GENERATOR — after each batch it yields
    (batch_size, n_written_so_far, failures_so_far) so a caller can drive a
    progress bar. A caller that wants no progress can exhaust it
    (`for _ in build_parquets(...): pass`) and read the final yield, or just
    `list(...)[-1]`. `failures` is a list of {row_hash, error}; one bad doc is
    logged there, never fatal.
    """
    n_written = 0
    failures = []
    for start in range(0, len(paths), batch_size):
        batch = paths[start:start + batch_size]

        records = {}
        for p in batch:
            try:
                with open(p, encoding="utf-8") as f:
                    records[p.stem] = json.load(f)
            except Exception as e:  # noqa: BLE001 — one bad file shouldn't halt
                failures.append({"row_hash": p.stem, "error": f"load: {e}"})

        # Collect every kept block-text across the batch for one pipe pass.
        block_texts = []
        for rec in records.values():
            for section in rec["sections"]:
                for block in section["blocks"]:
                    if block.get("decision") != "keep":
                        continue
                    kind = block.get("kind")
                    if kind == "table":
                        block_texts.extend(c["text"] for c in block.get("linearized", []))
                    elif kind in ("paragraph", "list"):
                        block_texts.append(block.get("content", ""))

        cache = segment_texts_batch(nlp, block_texts, batch_size=256)

        def segment(text):
            cached = cache.get(text)
            return cached if cached is not None else _sents(nlp, text)

        for row_hash, rec in records.items():
            try:
                rows = build_doc_rows(rec, segment)
                write_parquet(row_hash, rows, catalog.get(row_hash, {}))
                n_written += 1
            except Exception as e:  # noqa: BLE001 — log + continue
                failures.append({"row_hash": row_hash, "error": str(e)})
        yield len(batch), n_written, failures


def main() -> None:
    parser = argparse.ArgumentParser(description="Build sentence parquet from judged sections")
    parser.add_argument("--limit", type=int, default=0, help="Process at most N pending docs (0 = all)")
    parser.add_argument("--batch-size", type=int, default=2000, help="Docs per spaCy batch (default: 2000)")
    args = parser.parse_args()

    if not INPUT_DIR.is_dir():
        print(f"ERROR: input dir {INPUT_DIR}/ not found. Run s3_build_sections.py first.")
        return
    if not CATALOG_PATH.exists():
        print(f"ERROR: {CATALOG_PATH} not found. Run s0_build_catalog.py first.")
        return

    OUTPUT_DIR.mkdir(exist_ok=True)
    LOG_DIR.mkdir(exist_ok=True)

    print("Loading catalog metadata...")
    catalog = load_catalog()

    print("Loading spaCy (senter)...")
    nlp = load_nlp()

    print("Finding pending docs...")
    todo = find_pending()
    if args.limit > 0:
        todo = todo[: args.limit]
    if not todo:
        print("Nothing to do — all sections already have candidate-audit files.")
        return
    print(f"  {len(todo):,} docs to process")

    n_written = 0
    failures = []
    bar = tqdm(total=len(todo), unit="doc", desc="Segmenting")
    try:
        for batch_n, n_written, failures in build_parquets(
                todo, nlp, catalog, batch_size=args.batch_size):
            bar.update(batch_n)
            bar.set_postfix(written=n_written, failed=len(failures))
    except KeyboardInterrupt:
        bar.close()
        print(f"\nInterrupted. Wrote {n_written:,} parquets before stopping; rerun to resume.")
        return
    bar.close()

    if failures:
        log_path = LOG_DIR / "sentences_failed.json"
        with open(log_path, "w", encoding="utf-8") as f:
            json.dump(failures, f, indent=2)
        print(f"  {len(failures):,} failures logged to {log_path}")

    print(f"\nDone: {n_written:,} parquets written, {len(failures):,} failed.")


if __name__ == "__main__":
    main()
