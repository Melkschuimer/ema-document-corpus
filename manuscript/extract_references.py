"""Extract scientific-reference candidates from Docling Markdown.

Uses the pretrained References Tractor SPAN and TYPE models directly through
Hugging Face Transformers. The output retains every SPAN candidate and its raw
TYPE classification; analysis notebooks decide which score threshold to apply.

The script uses every visible CUDA GPU, one process per GPU. On machines without
CUDA it falls back to Apple MPS and then CPU. Output is deterministic by input
filename and written atomically as one JSON object per document.

Only documents in the committed catalog (00_catalog/catalog.jsonl) are processed:
one Markdown file per unique row_hash. Markdown files left over from rows that
have since changed or disappeared are ignored.

Examples:
    python manuscript/extract_references.py --max-input-bytes 4000000
    python manuscript/extract_references.py
    python manuscript/extract_references.py --limit 100
    python manuscript/extract_references.py --device cpu
    python manuscript/extract_references.py -o manuscript/reference_extraction/reference_spans.jsonl

The analysis notebook reads the gzipped copy that is committed to the repository:
    gzip -9 manuscript/reference_extraction/reference_spans.jsonl

Runtime dependencies (not part of the core pipeline environment):
    uv sync --extra references
"""

from __future__ import annotations

import argparse
import hashlib
import json
import multiprocessing as mp
import os
import queue
import time
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path
from typing import Callable

from tqdm import tqdm

VERSION = "0.2.0"
DEFAULT_INPUT_DIR = Path("02_docling_markdown")
DEFAULT_CATALOG_PATH = Path("00_catalog/catalog.jsonl")
DEFAULT_OUTPUT_PATH = Path("manuscript/reference_extraction/reference_spans.jsonl")

SPAN_MODEL = "SIRIS-Lab/citation-parser-SPAN"
SPAN_REVISION = "162a74aba8c066170b33cba21dee0aa8e987793b"
TYPE_MODEL = "SIRIS-Lab/citation-parser-TYPE"
TYPE_REVISION = "3744ac8b45f1575698be64058582222f00d78cfd"

MAX_CHARS = 2_000
OVERSIZED_LINE_OVERLAP_CHARS = 500
CUDA_SPAN_BATCH_SIZE = 2
OTHER_SPAN_BATCH_SIZE = 1
TYPE_BATCH_SIZE = 32
DOCUMENT_BLOCK_SIZE = 100


def chunk_text_by_newline(
    text: str,
    max_chars: int = MAX_CHARS,
    overlap_chars: int | None = None,
):
    """References Tractor's chunker, with overlapping splits for oversized lines."""
    if overlap_chars is None:
        overlap_chars = min(OVERSIZED_LINE_OVERLAP_CHARS, max_chars // 4)
    if not 0 <= overlap_chars < max_chars:
        raise ValueError("overlap_chars must be smaller than max_chars")

    chunks = []
    current_chunk = ""
    current_start = 0
    cursor = 0

    for line in text.split("\n"):
        line_with_newline = line + "\n"
        if len(line) > max_chars:
            if current_chunk.strip():
                chunks.append((current_chunk.rstrip("\n"), current_start))
                current_chunk = ""

            start = 0
            while start < len(line):
                end = min(start + max_chars, len(line))
                chunks.append((line[start:end], cursor + start))
                if end == len(line):
                    break
                start = end - overlap_chars

            cursor += len(line_with_newline)
            current_start = cursor
            continue

        if (
            len(current_chunk) + len(line_with_newline) > max_chars
            and current_chunk.strip()
        ):
            chunks.append((current_chunk.rstrip("\n"), current_start))
            current_start = cursor
            current_chunk = ""
        current_chunk += line_with_newline
        cursor += len(line_with_newline)

    if current_chunk.strip():
        chunks.append((current_chunk.rstrip("\n"), current_start))
    return chunks


def group_adjacent_spans(spans: list[dict], text: str) -> list[dict]:
    """Merge adjacent same-label spans unless a newline separates them."""
    if not spans:
        return []

    spans = sorted(spans, key=lambda span: span["start"])
    grouped = []
    current = spans[0].copy()
    for span in spans[1:]:
        between = text[current["end"] : span["start"]]
        touching = span["start"] <= current["end"] + 1 or not between.strip()
        if (
            span["entity_group"] == current["entity_group"]
            and touching
            and "\n" not in between
        ):
            current["end"] = max(current["end"], span["end"])
            current["word"] = text[current["start"] : current["end"]]
        else:
            grouped.append(current)
            current = span.copy()
    grouped.append(current)
    return grouped


def extract_reference_list(entities: list[dict], text: str, max_gap: int = 2):
    """Return References Tractor CITATION_SPAN records with nearby IDs."""
    references = []
    for index, entity in enumerate(entities):
        if entity["entity_group"] != "CITATION_SPAN":
            continue

        citation_id = None
        if index > 0:
            previous = entities[index - 1]
            if (
                previous["entity_group"] == "CITATION_ID"
                and entity["start"] - previous["end"] <= max_gap
            ):
                citation_id = (
                    text[previous["start"] : previous["end"]]
                    .translate(str.maketrans("", "", "[]()"))
                    .strip()
                )

        references.append(
            {
                "id": citation_id,
                "start": entity["start"],
                "end": entity["end"],
                "text": text[entity["start"] : entity["end"]]
                .replace("\n", " ")
                .strip(),
            }
        )
    return references


def partition_contiguous(paths: list[Path], parts: int) -> list[list[Path]]:
    """Split sorted paths into contiguous shards whose sizes differ by at most one."""
    size, remainder = divmod(len(paths), parts)
    shards = []
    start = 0
    for rank in range(parts):
        stop = start + size + (rank < remainder)
        shards.append(paths[start:stop])
        start = stop
    return shards


def pick_devices(requested: str, max_gpus: int | None = None) -> list[str]:
    import torch

    if max_gpus is not None and max_gpus < 1:
        raise ValueError("max_gpus must be at least 1")

    if requested in {"auto", "cuda"} and torch.cuda.is_available():
        count = torch.cuda.device_count()
        if max_gpus is not None:
            count = min(count, max_gpus)
        return [f"cuda:{index}" for index in range(count)]
    if requested == "cuda":
        raise RuntimeError("CUDA requested but no CUDA device is available")

    mps = getattr(torch.backends, "mps", None)
    if requested in {"auto", "mps"} and mps is not None and mps.is_available():
        return ["mps"]
    if requested == "mps":
        raise RuntimeError("MPS requested but no MPS device is available")
    return ["cpu"]


def download_models() -> tuple[str, str]:
    """Download each pinned model once before GPU workers are spawned."""
    from huggingface_hub import snapshot_download

    span_path = snapshot_download(SPAN_MODEL, revision=SPAN_REVISION)
    type_path = snapshot_download(TYPE_MODEL, revision=TYPE_REVISION)
    return span_path, type_path


def load_pipelines(span_path: str, type_path: str, device: str):
    """Load native-FP32 SPAN and TYPE pipelines on one device."""
    import torch
    from transformers import (
        AutoModelForTokenClassification,
        AutoTokenizer,
        BertConfig,
        BertForSequenceClassification,
        BertTokenizerFast,
        pipeline,
    )

    if device.startswith("cuda"):
        torch.cuda.set_device(int(device.split(":", 1)[1]))

    span_pipeline = pipeline(
        "ner",
        model=AutoModelForTokenClassification.from_pretrained(span_path),
        tokenizer=AutoTokenizer.from_pretrained(span_path),
        aggregation_strategy="simple",
        device=device,
    )

    config_data = json.loads((Path(type_path) / "config.json").read_text())
    config_data["id2label"] = {0: "False", 1: "True"}
    config_data["label2id"] = {"False": 0, "True": 1}
    type_config = BertConfig.from_dict(config_data)
    type_pipeline = pipeline(
        "text-classification",
        model=BertForSequenceClassification.from_pretrained(
            type_path, config=type_config
        ),
        tokenizer=BertTokenizerFast.from_pretrained(type_path),
        device=device,
    )
    return span_pipeline, type_pipeline


def extract_documents(
    paths: list[Path],
    span_pipeline,
    type_pipeline,
    span_batch_size: int,
    type_batch_size: int,
) -> list[dict]:
    documents = []
    chunk_records = []
    for document_index, path in enumerate(paths):
        text = path.read_text(encoding="utf-8")
        documents.append({"path": path, "text": text, "entities": []})
        for chunk, offset in chunk_text_by_newline(text):
            chunk_records.append((document_index, chunk, offset))

    # Global length bucketing fills batches and minimizes padding within each block.
    chunk_records.sort(key=lambda record: len(record[1]))
    outputs = (
        span_pipeline(
            [chunk for _, chunk, _ in chunk_records],
            batch_size=span_batch_size,
        )
        if chunk_records
        else []
    )
    for (document_index, _, offset), chunk_entities in zip(chunk_records, outputs):
        text = documents[document_index]["text"]
        for entity in chunk_entities:
            start = entity["start"] + offset
            end = entity["end"] + offset
            documents[document_index]["entities"].append(
                {
                    "entity_group": entity["entity_group"],
                    "start": start,
                    "end": end,
                    "word": text[start:end],
                    "score": entity["score"],
                }
            )

    rows = []
    type_records = []
    for document_index, document in enumerate(documents):
        references = extract_reference_list(
            group_adjacent_spans(document["entities"], document["text"]),
            document["text"],
        )
        rows.append(
            {
                "row_hash": document["path"].stem,
                "character_count": len(document["text"]),
                "references": references,
            }
        )
        type_records.extend(
            (document_index, reference_index, reference["text"])
            for reference_index, reference in enumerate(references)
        )

    type_records.sort(key=lambda record: len(record[2]))
    if type_records:
        type_results = type_pipeline(
            [text for _, _, text in type_records],
            batch_size=type_batch_size,
            truncation=True,
        )
        for (document_index, reference_index, _), result in zip(
            type_records, type_results
        ):
            reference = rows[document_index]["references"][reference_index]
            label = result["label"]
            reference["type_label"] = label is True or str(label).casefold() == "true"
            reference["type_score"] = result["score"]
    return rows


def extract_document(
    path: Path,
    span_pipeline,
    type_pipeline,
    span_batch_size: int,
    type_batch_size: int,
) -> dict:
    return extract_documents(
        [path], span_pipeline, type_pipeline, span_batch_size, type_batch_size
    )[0]


def prepare_checkpoint(checkpoint_path: Path, paths: list[Path]) -> int:
    """Validate a JSONL checkpoint and keep only its last complete block."""
    offsets = [0]
    if checkpoint_path.exists():
        with checkpoint_path.open("rb") as checkpoint:
            while line := checkpoint.readline():
                try:
                    row = json.loads(line)
                except (json.JSONDecodeError, UnicodeDecodeError):
                    break
                index = len(offsets) - 1
                if index >= len(paths) or row.get("row_hash") != paths[index].stem:
                    raise RuntimeError(
                        f"Checkpoint does not match input at document {index + 1}: "
                        f"{checkpoint_path}"
                    )
                offsets.append(checkpoint.tell())

        completed = len(offsets) - 1
        resume_at = (
            completed
            if completed == len(paths)
            else completed - completed % DOCUMENT_BLOCK_SIZE
        )
        with checkpoint_path.open("r+b") as checkpoint:
            checkpoint.truncate(offsets[resume_at])
        return resume_at
    return 0


def process_shard(
    paths: list[Path],
    part_path: Path,
    span_path: str,
    type_path: str,
    device: str,
    span_batch_size: int,
    type_batch_size: int,
    progress: Callable[[int], None],
) -> None:
    tmp_path = part_path.with_suffix(part_path.suffix + ".tmp")
    if part_path.exists():
        completed = prepare_checkpoint(part_path, paths)
        if completed != len(paths):
            raise RuntimeError(f"Incomplete final part file: {part_path}")
        progress(completed)
        return

    completed = prepare_checkpoint(tmp_path, paths)
    if completed:
        print(f"Resuming {part_path.name} at {completed:,}/{len(paths):,} documents")
        progress(completed)
    if completed == len(paths):
        os.replace(tmp_path, part_path)
        return

    span_pipeline, type_pipeline = load_pipelines(span_path, type_path, device)
    with tmp_path.open("a", encoding="utf-8") as output:
        for start in range(completed, len(paths), DOCUMENT_BLOCK_SIZE):
            rows = extract_documents(
                paths[start : start + DOCUMENT_BLOCK_SIZE],
                span_pipeline,
                type_pipeline,
                span_batch_size,
                type_batch_size,
            )
            for row in rows:
                output.write(json.dumps(row, ensure_ascii=True, separators=(",", ":")))
                output.write("\n")
            output.flush()
            os.fsync(output.fileno())
            progress(len(rows))
    os.replace(tmp_path, part_path)


def _worker(
    paths: list[Path],
    part_path: Path,
    span_path: str,
    type_path: str,
    device: str,
    span_batch_size: int,
    type_batch_size: int,
    progress_queue,
) -> None:
    process_shard(
        paths,
        part_path,
        span_path,
        type_path,
        device,
        span_batch_size,
        type_batch_size,
        progress_queue.put,
    )


def merge_parts(part_paths: list[Path], output_path: Path) -> None:
    tmp_path = output_path.with_suffix(output_path.suffix + ".tmp")
    with tmp_path.open("wb") as output:
        for part_path in part_paths:
            with part_path.open("rb") as part:
                while chunk := part.read(1024 * 1024):
                    output.write(chunk)
    os.replace(tmp_path, output_path)


def file_sha256(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def summarize_output(path: Path) -> tuple[int, int]:
    documents = 0
    references = 0
    with path.open(encoding="utf-8") as file:
        for line in file:
            row = json.loads(line)
            documents += 1
            references += len(row["references"])
    return documents, references


def catalog_row_hashes(catalog_path: Path) -> set[str]:
    with catalog_path.open(encoding="utf-8") as file:
        return {json.loads(line)["row_hash"] for line in file}


def select_input_paths(
    input_dir: Path, catalog_path: Path, max_input_bytes: int | None = None
) -> tuple[list[Path], list[dict]]:
    candidates = (input_dir / f"{row_hash}.md" for row_hash in catalog_row_hashes(catalog_path))
    sized_paths = [
        (path, path.stat().st_size)
        for path in sorted(candidates)
        if path.is_file()
    ]
    if max_input_bytes is None:
        return [path for path, _ in sized_paths], []
    return (
        [path for path, size in sized_paths if size <= max_input_bytes],
        [
            {"row_hash": path.stem, "bytes": size}
            for path, size in sized_paths
            if size > max_input_bytes
        ],
    )


def write_meta(
    output_path: Path,
    input_dir: Path,
    catalog_path: Path,
    input_count: int,
    devices: list[str],
    span_batch_size: int,
    type_batch_size: int,
    processing_seconds: float,
    max_input_bytes: int | None = None,
    excluded_inputs: list[dict] | None = None,
) -> Path:
    output_documents, span_candidates = summarize_output(output_path)
    meta = {
        "generated_by": f"extract_references.py v{VERSION}",
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "input_directory": str(input_dir),
        "catalog": str(catalog_path),
        "catalog_jsonl_sha256": file_sha256(catalog_path),
        "input_documents": input_count,
        "output_documents": output_documents,
        "span_candidates": span_candidates,
        "models": {
            "span": {"name": SPAN_MODEL, "revision": SPAN_REVISION},
            "type": {"name": TYPE_MODEL, "revision": TYPE_REVISION},
        },
        "precision": "float32",
        "devices": devices,
        "max_chunk_chars": MAX_CHARS,
        "oversized_line_overlap_chars": OVERSIZED_LINE_OVERLAP_CHARS,
        "document_block_size": DOCUMENT_BLOCK_SIZE,
        "span_batch_size": span_batch_size,
        "type_batch_size": type_batch_size,
        "processing_seconds": processing_seconds,
        "torch_version": version("torch"),
        "transformers_version": version("transformers"),
        "output_sha256": file_sha256(output_path),
    }
    if max_input_bytes is not None:
        meta["max_input_bytes"] = max_input_bytes
        meta["excluded_input_documents"] = len(excluded_inputs or [])
        meta["excluded_inputs"] = excluded_inputs or []
    meta_path = output_path.with_suffix(".meta.json")
    tmp_path = meta_path.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp_path, meta_path)
    return meta_path


def run_extraction(
    input_dir: Path,
    output_path: Path,
    catalog_path: Path = DEFAULT_CATALOG_PATH,
    requested_device: str = "auto",
    max_gpus: int | None = None,
    limit: int | None = None,
    overwrite: bool = False,
    max_input_bytes: int | None = None,
) -> dict:
    paths, excluded_inputs = select_input_paths(input_dir, catalog_path, max_input_bytes)
    if limit is not None:
        paths = paths[:limit]
    if not paths:
        raise FileNotFoundError(f"No Markdown files found in {input_dir}")
    if output_path.exists() and not overwrite:
        raise FileExistsError(f"Output exists: {output_path} (use --overwrite)")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    devices = pick_devices(requested_device, max_gpus)
    devices = devices[: len(paths)]
    span_batch_size = (
        CUDA_SPAN_BATCH_SIZE if devices[0].startswith("cuda") else OTHER_SPAN_BATCH_SIZE
    )

    print("Downloading/loading pinned models...")
    span_path, type_path = download_models()
    shards = partition_contiguous(paths, len(devices))
    part_paths = [
        output_path.with_suffix(output_path.suffix + f".part-{rank}")
        for rank in range(len(devices))
    ]
    if overwrite:
        output_path.unlink(missing_ok=True)
        output_path.with_suffix(".meta.json").unlink(missing_ok=True)
        for part_path in part_paths:
            part_path.unlink(missing_ok=True)
            part_path.with_suffix(part_path.suffix + ".tmp").unlink(missing_ok=True)

    started = time.monotonic()
    if len(devices) == 1:
        with tqdm(
            total=len(paths), desc="Extracting references", unit="document"
        ) as bar:
            process_shard(
                shards[0],
                part_paths[0],
                span_path,
                type_path,
                devices[0],
                span_batch_size,
                TYPE_BATCH_SIZE,
                bar.update,
            )
    else:
        context = mp.get_context("spawn")
        progress_queue = context.Queue()
        processes = [
            context.Process(
                target=_worker,
                args=(
                    shard,
                    part_path,
                    span_path,
                    type_path,
                    device,
                    span_batch_size,
                    TYPE_BATCH_SIZE,
                    progress_queue,
                ),
            )
            for shard, part_path, device in zip(shards, part_paths, devices)
        ]
        for process in processes:
            process.start()

        try:
            with tqdm(
                total=len(paths), desc="Extracting references", unit="document"
            ) as bar:
                while bar.n < len(paths):
                    try:
                        bar.update(progress_queue.get(timeout=0.5))
                    except queue.Empty:
                        failed = [
                            process
                            for process in processes
                            if process.exitcode not in (None, 0)
                        ]
                        if failed:
                            for process in processes:
                                if process.is_alive():
                                    process.terminate()
                            break
                        if not any(process.is_alive() for process in processes):
                            break
        except KeyboardInterrupt:
            for process in processes:
                process.terminate()
            raise
        finally:
            for process in processes:
                process.join()

        failed = [process.exitcode for process in processes if process.exitcode != 0]
        if failed:
            raise RuntimeError(f"Reference extraction workers failed: {failed}")

    merge_parts(part_paths, output_path)
    for part_path in part_paths:
        part_path.unlink()
    processing_seconds = time.monotonic() - started
    meta_path = write_meta(
        output_path,
        input_dir,
        catalog_path,
        len(paths),
        devices,
        span_batch_size,
        TYPE_BATCH_SIZE,
        processing_seconds,
        max_input_bytes,
        excluded_inputs,
    )
    documents, references = summarize_output(output_path)
    return {
        "output_path": output_path,
        "meta_path": meta_path,
        "documents": documents,
        "references": references,
        "devices": devices,
        "processing_seconds": processing_seconds,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("-i", "--input-dir", type=Path, default=DEFAULT_INPUT_DIR)
    parser.add_argument("-o", "--output", type=Path, default=DEFAULT_OUTPUT_PATH)
    parser.add_argument("--catalog", type=Path, default=DEFAULT_CATALOG_PATH)
    parser.add_argument(
        "--device", choices=("auto", "cuda", "mps", "cpu"), default="auto"
    )
    parser.add_argument("--max-gpus", type=int, help="maximum visible CUDA GPUs to use")
    parser.add_argument("--limit", type=int, help="process only the first N files")
    parser.add_argument(
        "--max-input-bytes", type=int, help="skip input files larger than this"
    )
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args()

    result = run_extraction(
        args.input_dir,
        args.output,
        catalog_path=args.catalog,
        requested_device=args.device,
        max_gpus=args.max_gpus,
        limit=args.limit,
        overwrite=args.overwrite,
        max_input_bytes=args.max_input_bytes,
    )
    print(
        f"Wrote {result['documents']:,} documents and "
        f"{result['references']:,} candidates to {result['output_path']}"
    )
    print(f"Metadata: {result['meta_path']}")
    print(f"Devices: {', '.join(result['devices'])}")
    print(f"Processing time: {result['processing_seconds']:,.1f}s")


if __name__ == "__main__":
    main()
