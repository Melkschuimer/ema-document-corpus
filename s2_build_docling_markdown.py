"""
Convert raw EMA documents to docling markdown: 01_raw_files/{row_hash}.{ext} ->
02_docling_markdown/{row_hash}.md.

Stage between download and sections (01_raw_files/ -> 02_docling_markdown/ -> 03_sections/).
Each supported raw file is run through docling's PDF/Office pipeline and its
markdown export written content-addressed by row_hash (the identity spine — see
pipeline_utils.py). Output is keyed by stem, so "what's pending" is a directory diff
against 02_docling_markdown/: a doc is pending iff its raw file is a supported format
and no 02_docling_markdown/{row_hash}.md exists. No manifests, resumable by
construction (Ctrl-C and rerun picks up where it left).

Output is content-identical (not byte-identical) to the corpus already in
02_docling_markdown/: same code path and pipeline settings as the corpus build. A
docling version bump and the small output drift it brings are accepted as
improvement, not fought.

Two entry points share one core (convert_one):
  - convert_pending(): the full-corpus loop. Resumable, paced by a worker pool,
    failures logged. Defaults to CPU — slow but dependency-light; --device cuda/mps
    lets the maintainer accelerate a full rebuild.
  - convert_one(src, converter): convert a single file. The all-in-one updater
    imports this with a long-lived ConverterProcess, which loads Docling lazily
    and replaces its child after a timeout or failure.

NEVER overwrites an existing 02_docling_markdown/{row_hash}.md: the pending diff skips
done docs, and convert_one itself refuses to write over an existing destination
unless explicitly told to (overwrite=True). The existing 67,891-doc corpus is
never touched by a normal run.

Usage:
    python s2_build_docling_markdown.py                 # all pending (CPU)
    python s2_build_docling_markdown.py --limit 5       # first 5 pending (smoke test)
    python s2_build_docling_markdown.py --workers 4
    python s2_build_docling_markdown.py --device cuda   # maintainer full rebuild
    python s2_build_docling_markdown.py --dry-run       # report pending count + exit
    python s2_build_docling_markdown.py --calibrate 5   # diff N already-converted docs
"""

import argparse
import difflib
import json
import os
import signal
import sys
import time
from collections import Counter, deque
from contextlib import closing
from multiprocessing import get_context
from pathlib import Path

from tqdm import tqdm

INPUT_DIR = Path("01_raw_files")
OUTPUT_DIR = Path("02_docling_markdown")
LOG_DIR = Path("logs")

# docling-native formats only. Cross-referencing the existing corpus against
# 01_raw_files/ extensions shows exactly these four were converted (pdf, docx, xlsx,
# pptx); legacy binary (.doc/.xls/.ppt), zip, json, and images were skipped. We
# match that inclusion policy rather than invent a new one.
SUPPORTED_EXTS = {"pdf", "docx", "xlsx", "pptx"}

DEFAULT_TIMEOUT = 300  # per-file wall-clock cap, excluding pipeline initialization

# CPU threads docling's inference uses (num_threads in AcceleratorOptions). It's
# an intra-process knob, so it MULTIPLIES with --workers (the process pool):
# workers × threads over your core count = oversubscription, which slows things
# down. So the sweet spot depends on the run: single-worker (updater, calibrate,
# --workers 1) wants a high thread count (~physical cores); a multi-worker pool
# wants a low one so the product stays near the core count. Purely a speed knob —
# never changes output. Was hardcoded to 4; now surfaced + a tuneable CLI flag.
DEFAULT_NUM_THREADS = 4

# docling pipeline settings — carried over verbatim from the corpus build so new
# output stays on the same code path.
DO_OCR = False
DO_TABLE_STRUCTURE = True
TABLE_FORMER_MODE = "FAST"

# ── converter construction ────────────────────────────────────────────────────

def pick_device(requested: str = "auto") -> str:
    """Resolve a device string, auto-selecting the best accelerator when asked.

    "auto" (the default) probes torch for CUDA, then Apple MPS, falling back to
    CPU — docling on CPU is the slow path, so a partial/full run should use the
    GPU whenever one is present without the maintainer having to remember --device.
    An explicit cpu/cuda/mps is honored verbatim (no probing, no override).
    """
    if requested != "auto":
        return requested
    try:
        import torch
        if torch.cuda.is_available():
            return "cuda"
        mps = getattr(torch.backends, "mps", None)
        if mps is not None and mps.is_available():
            return "mps"
    except Exception:  # noqa: BLE001 — torch missing/broken → just use CPU
        pass
    return "cpu"


def build_converter(device: str = "cpu", num_threads: int = DEFAULT_NUM_THREADS):
    """Construct a docling DocumentConverter with the corpus pipeline settings.

    Expensive (loads ML models) — build once and reuse. `device` is one of
    cpu/cuda/mps, mapped to docling's AcceleratorDevice. `num_threads` is the CPU
    thread count for docling's inference (speed only, never changes output).
    """
    from docling.document_converter import DocumentConverter, PdfFormatOption
    from docling.datamodel.base_models import InputFormat
    from docling.datamodel.pipeline_options import (
        AcceleratorDevice,
        AcceleratorOptions,
        PdfPipelineOptions,
        TableStructureOptions,
        TableFormerMode,
    )

    device_map = {
        "cpu": AcceleratorDevice.CPU,
        "cuda": AcceleratorDevice.CUDA,
        "mps": AcceleratorDevice.MPS,
    }
    accel = AcceleratorOptions(num_threads=num_threads, device=device_map[device])
    pipeline_opts = PdfPipelineOptions(
        do_ocr=DO_OCR,
        do_table_structure=DO_TABLE_STRUCTURE,
        table_structure_options=TableStructureOptions(mode=TableFormerMode.FAST),
        accelerator_options=accel,
    )
    return DocumentConverter(
        format_options={InputFormat.PDF: PdfFormatOption(pipeline_options=pipeline_opts)}
    )


# ── per-doc core (importable by the updater) ───────────────────────────────────

def convert_one(src_path: Path, converter, *, timeout: int = DEFAULT_TIMEOUT,
                overwrite: bool = False,
                output_dir: Path | None = None) -> tuple[str, "Path | None", "str | None"]:
    """Convert through a reusable ConverterProcess; only the parent commits output.

    Returns (status, destination, error), preserving unsupported/skipped/ok/failed.
    Existing markdown is skipped unless overwrite=True. Initialization is outside
    the deadline; conversion, export, page counting and temporary writes are inside.
    """
    dest = (OUTPUT_DIR if output_dir is None else output_dir) / f"{src_path.stem}.md"
    try:
        result = converter.start(src_path, dest, timeout, overwrite=overwrite)
        while result is None:
            result = converter.poll()
            if result is None:
                time.sleep(0.01)
        return result
    except BaseException:
        converter.close()
        raise


# ── worker plumbing ─────────────────────────────────────────────────────────────

def _conversion_worker(connection, device, num_threads, factory):
    """Spawn-safe child: initialize lazily, then write only parent-named temp files."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    try:
        from docling.datamodel.base_models import InputFormat

        converter = factory(device, num_threads)
        while True:
            src = connection.recv()
            if src is None:
                return
            # Docling caches these pipelines. Explicit initialization keeps model
            # loading out of the document deadline without opening the document.
            converter.initialize_pipeline(InputFormat(src.suffix.lower().lstrip(".")))
            connection.send(("ready", 0, None))
            tmp = connection.recv()
            result = converter.convert(str(src))
            tmp.write_text(result.document.export_to_markdown(), encoding="utf-8")
            connection.send(("done", _page_count(src), None))
    except EOFError:
        pass
    except Exception as exc:  # one failed document discards potentially broken state
        connection.send(("failed", 0, str(exc)))
    finally:
        connection.close()


class ConverterProcess:
    """One warm converter, supervised in the parent using the spawn start method.

    start/poll also let the batch loop supervise several children without threads.
    A zero timeout disables the deadline, matching the previous alarm(0) behavior.
    """

    def __init__(self, device="cpu", num_threads=DEFAULT_NUM_THREADS, *,
                 factory=build_converter):
        self.device = device
        self.num_threads = num_threads
        self.factory = factory
        self.process = None
        self.connection = None
        self.tmp = None
        self.deadline = None
        self.pages = 0

    def start(self, src, dest, timeout, *, overwrite=False):
        if timeout < 0:
            raise ValueError("timeout must be non-negative")
        self.pages = 0
        if src.suffix.lower().lstrip(".") not in SUPPORTED_EXTS:
            return "unsupported", None, None
        if dest.exists() and not overwrite:
            return "skipped", dest, None
        self.dest = dest
        self.tmp = dest.with_suffix(".md.tmp")
        self.timeout = timeout
        self.deadline = None
        try:
            dest.parent.mkdir(parents=True, exist_ok=True)
            if self.process is None:
                ctx = get_context("spawn")
                self.connection, child = ctx.Pipe()
                self.process = ctx.Process(
                    target=_conversion_worker,
                    args=(child, self.device, self.num_threads, self.factory),
                )
                try:
                    self.process.start()
                finally:
                    child.close()
            self.connection.send(src)
        except Exception as exc:
            self.close()
            return "failed", dest, str(exc)
        return None

    def poll(self):
        try:
            if self.deadline is not None and time.monotonic() >= self.deadline:
                raise TimeoutError(f"timed out after {self.timeout}s")
            if self.connection.poll():
                status, self.pages, error = self.connection.recv()
                if status == "failed":
                    raise RuntimeError(error)
                if status == "ready":
                    self.deadline = (time.monotonic() + self.timeout
                                     if self.timeout else None)
                    self.connection.send(self.tmp)
                    return None
                # Check again after receiving: no late result can become final.
                if self.deadline is not None and time.monotonic() >= self.deadline:
                    raise TimeoutError(f"timed out after {self.timeout}s")
                os.replace(self.tmp, self.dest)
                self.tmp = None
                self.deadline = None
                return "ok", self.dest, None
            if not self.process.is_alive():
                raise RuntimeError(f"converter exited (code {self.process.exitcode})")
        except Exception as exc:
            error = str(exc) or "converter exited without a result"
            self.close()
            return "failed", self.dest, error
        return None

    def close(self):
        """Stop the writer before removing its temporary file, including on Ctrl-C."""
        if self.process is not None:
            if self.process.pid is not None:
                if self.tmp is None and self.process.is_alive():
                    try:
                        self.connection.send(None)
                    except (EOFError, OSError):
                        pass
                    self.process.join(timeout=1)
                if self.process.is_alive():
                    self.process.terminate()
                self.process.join(timeout=1)
                if self.process.is_alive():
                    self.process.kill()
                    self.process.join()
            self.process.close()
            self.process = None
        if self.connection is not None:
            self.connection.close()
            self.connection = None
        if self.tmp is not None:
            self.tmp.unlink(missing_ok=True)
            self.tmp = None
        self.deadline = None


def _page_count(src_path: Path) -> int:
    if src_path.suffix.lower() != ".pdf":
        return 0
    try:
        import pypdfium2 as pdfium
        pdf = pdfium.PdfDocument(str(src_path))
        n = len(pdf)
        pdf.close()
        return n
    except Exception:
        return 0


def _convert_pending(pending, workers, timeout, device, num_threads):
    if workers < 1:
        raise ValueError("workers must be at least 1")
    converters = [ConverterProcess(device, num_threads)
                  for _ in range(min(workers, len(pending)))]
    sources = deque(pending)
    active = {}
    try:
        while sources or active:
            for converter in converters:
                if converter not in active:
                    if not sources:
                        continue
                    src = sources.popleft()
                    result = converter.start(src, OUTPUT_DIR / f"{src.stem}.md", timeout)
                    active[converter] = src
                else:
                    result = converter.poll()
                if result is not None:
                    src = active.pop(converter)
                    status, _, error = result
                    yield str(src), status, converter.pages, error
            if active:
                time.sleep(0.01)
    finally:
        for converter in converters:
            converter.close()


# ── pending discovery ────────────────────────────────────────────────────────────

def find_pending() -> list[Path]:
    """Supported raw files whose docling markdown does not yet exist.

    Directory diff (one scan of each side), deterministic order. Already-converted
    docs are never selected — the first layer of the never-overwrite guarantee.
    """
    done = {p.stem for p in OUTPUT_DIR.glob("*.md")} if OUTPUT_DIR.is_dir() else set()
    pending = [
        p for p in INPUT_DIR.iterdir()
        if p.is_file()
        and p.suffix.lower().lstrip(".") in SUPPORTED_EXTS
        and p.stem not in done
    ]
    return sorted(pending)


def _fmt_size(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f}{unit}" if unit != "B" else f"{int(n)}B"
        n /= 1024
    return f"{n:.1f}TB"


# ── full-corpus loop ─────────────────────────────────────────────────────────────

def convert_pending(limit: int = 0, workers: int = 2, timeout: int = DEFAULT_TIMEOUT,
                    device: str = "cpu", dry_run: bool = False,
                    num_threads: int = DEFAULT_NUM_THREADS) -> None:
    """Convert every pending raw file, pooled, resumable."""
    pending = find_pending()
    if limit > 0:
        pending = pending[:limit]

    if dry_run:
        n_done = len(list(OUTPUT_DIR.glob("*.md"))) if OUTPUT_DIR.is_dir() else 0
        print(f"{len(pending):,} documents pending conversion "
              f"(02_docling_markdown/ already has {n_done:,} entries).")
        if pending:
            exts = Counter(p.suffix.lower().lstrip(".") for p in pending)
            print("  by ext: " + ", ".join(f"{e}:{c}" for e, c in exts.most_common()))
        return
    if not pending:
        print("Nothing to convert — every supported raw file has docling markdown.")
        return

    OUTPUT_DIR.mkdir(exist_ok=True)
    LOG_DIR.mkdir(exist_ok=True)

    total_size = sum(p.stat().st_size for p in pending)
    print(f"{len(pending):,} documents to convert ({_fmt_size(total_size)} total) "
          f"on {device} with {workers} worker(s), {num_threads} thread(s)/worker, "
          f"{timeout}s/file timeout")

    n_ok = n_failed = n_skipped = 0
    pages_done = 0
    failures: list[dict] = []
    t0 = time.time()

    results = _convert_pending(pending, workers, timeout, device, num_threads)
    bar = tqdm(total=len(pending), unit="doc", desc="Converting")
    try:
        for src, status, pages, err in results:
            pages_done += pages
            if status == "ok":
                n_ok += 1
            elif status == "skipped":
                n_skipped += 1
            else:  # failed (unsupported can't occur — pending is pre-filtered)
                n_failed += 1
                stem = Path(src).stem
                failures.append({"row_hash": stem, "ext": Path(src).suffix.lstrip("."),
                                 "error": err})
                tqdm.write(f"  FAIL {Path(src).name}: {err}")
            bar.update(1)
            elapsed = time.time() - t0
            page_rate = pages_done / elapsed if elapsed > 0 else 0
            bar.set_postfix(ok=n_ok, failed=n_failed, skipped=n_skipped,
                            pps=f"{page_rate:.1f}")
    except KeyboardInterrupt:
        print("\n\nInterrupted — terminating workers...")
        results.close()
        _write_failures(failures)
        print(f"Stopped: {n_ok:,} converted this run; rerun to resume.")
        return
    finally:
        results.close()
        bar.close()

    _write_failures(failures)
    elapsed = time.time() - t0
    print(f"\nDone in {elapsed:.1f}s — converted: {n_ok:,}, failed: {n_failed:,}, "
          f"skipped: {n_skipped:,}.")


def _write_failures(failures: list[dict]) -> None:
    if not failures:
        return
    LOG_DIR.mkdir(exist_ok=True)
    path = LOG_DIR / "convert_failed.json"
    with open(path, "w", encoding="utf-8") as f:
        json.dump(failures, f, indent=2)
    print(f"  {len(failures):,} failures logged to {path}")


# ── calibration (testing) ────────────────────────────────────────────────────────

def calibrate(n: int, device: str = "cpu", timeout: int = DEFAULT_TIMEOUT,
              num_threads: int = DEFAULT_NUM_THREADS) -> None:
    """Convert N already-converted docs to a scratch dir and diff vs stored md.

    The "are we on the same code path" check. Never touches 02_docling_markdown/ —
    writes only to tmp/calibrate/. Small drift is expected and reported, not fatal.
    """
    scratch = Path("tmp/calibrate")
    scratch.mkdir(parents=True, exist_ok=True)

    done_stems = {p.stem for p in OUTPUT_DIR.glob("*.md")}
    candidates = sorted(
        p for p in INPUT_DIR.iterdir()
        if p.is_file()
        and p.suffix.lower().lstrip(".") in SUPPORTED_EXTS
        and p.stem in done_stems
    )[:n]
    if not candidates:
        print("No already-converted docs to calibrate against.")
        return

    print(f"Calibrating {len(candidates)} doc(s) on {device} "
          f"({num_threads} thread(s)) vs stored markdown...\n")
    with closing(ConverterProcess(device, num_threads)) as converter:
        for src in candidates:
            stored = (OUTPUT_DIR / f"{src.stem}.md").read_text(
                encoding="utf-8", errors="replace"
            )
            status, dest, error = convert_one(
                src, converter, timeout=timeout, overwrite=True, output_dir=scratch
            )
            if status != "ok":
                print(f"  {src.name}: CONVERT FAILED — {error}")
                continue

            md = dest.read_text(encoding="utf-8")
            if md == stored:
                print(f"  {src.name}: IDENTICAL ({len(md):,} bytes)")
            else:
                ratio = difflib.SequenceMatcher(None, stored, md).ratio()
                diff_lines = sum(
                    1 for ln in difflib.unified_diff(stored.splitlines(), md.splitlines())
                    if ln and ln[0] in "+-" and not ln.startswith(("+++", "---"))
                )
                print(f"  {src.name}: DIFFERS — similarity {ratio:.4f}, "
                      f"{diff_lines} changed lines "
                      f"(stored {len(stored):,}B vs new {len(md):,}B)")
    print(f"\nScratch output in {scratch}/ (disposable). "
          "High similarity = same code path; small drift is acceptable.")


# ── CLI ──────────────────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(description="Convert raw EMA docs to docling markdown")
    parser.add_argument("--limit", type=int, default=0,
                        help="Convert at most N pending docs (0 = all)")
    parser.add_argument("--workers", type=int, default=2,
                        help="Parallel worker processes (default 2)")
    parser.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT,
                        help=f"Per-file timeout in seconds (default {DEFAULT_TIMEOUT})")
    parser.add_argument("--device", choices=("auto", "cpu", "cuda", "mps"), default="auto",
                        help="Accelerator device (default auto: cuda→mps→cpu)")
    parser.add_argument("--threads", type=int, default=DEFAULT_NUM_THREADS,
                        help=f"CPU threads per worker for docling inference "
                             f"(default {DEFAULT_NUM_THREADS}; speed only, never "
                             f"changes output). Multiplies with --workers, so keep "
                             f"workers×threads near your core count.")
    parser.add_argument("--dry-run", action="store_true",
                        help="Report pending count and exit")
    parser.add_argument("--calibrate", type=int, default=0, metavar="N",
                        help="Convert N already-done docs to tmp/ and diff vs stored")
    args = parser.parse_args()

    if not INPUT_DIR.is_dir():
        print(f"ERROR: input dir {INPUT_DIR}/ not found. Run s1_build_raw_files.py first.")
        sys.exit(1)

    device = pick_device(args.device)
    if args.device == "auto":
        print(f"Auto-selected device: {device}")

    if args.calibrate > 0:
        calibrate(args.calibrate, device=device, timeout=args.timeout,
                  num_threads=args.threads)
        return

    convert_pending(limit=args.limit, workers=args.workers, timeout=args.timeout,
                    device=device, dry_run=args.dry_run, num_threads=args.threads)


if __name__ == "__main__":
    main()
