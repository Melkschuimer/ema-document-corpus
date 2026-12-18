"""All-in-one updater: take a fresh EMA JSON and converge the whole dataset to it.

This is the orchestrator the per-stage scripts were built to feed (each exposes a
single-doc core — download_one, convert_one, build_records_batch, build_parquets —
specifically so this script can drive one document through every stage before the
next). It exists because a from-scratch download is days long (EMA rate-limits
hard), while a real update touches only a handful of changed rows: the updater
diffs the new JSON against the committed catalog and processes ONLY the difference.

Design:

  * IDENTITY is row_hash (pipeline_utils.row_hash) — a hash of the whole catalog
    row. The diff is purely set algebra over row_hash:
        to_process  = new_hashes - old_hashes   (new or changed rows)
        disappeared = old_hashes - new_hashes    (EMA dropped them → artifacts orphan)
        unchanged   = new_hashes & old_hashes     (already on disk, skip)
    The OLD raw JSON is never needed — 00_catalog/catalog.jsonl IS the memory of
    the prior state.

  * ARTIFACTS-FIRST, CATALOG-SWAP-AS-COMMIT. The new catalog is NOT written up
    front. We converge every pending doc's artifacts against the OLD catalog still
    in place, then call s0_build_catalog.build_catalog() ONCE as the single atomic
    commit point. A crash before that leaves the old catalog fully intact plus a
    pile of already-correct new artifacts; the next run re-diffs and finishes. No
    half-state is ever the committed state. No manifests — recovery is a directory
    scan, so deleting N artifacts just re-flags them pending next run.

  * PACING. One DOWNLOAD per --pace seconds (default 15, the rate-limit ceiling).
    The per-doc convert/sections/sentences compute happens between network hits,
    so downloads never exceed 1/pace regardless of how slow the compute is.

  * GATED. Dry-run prints the diff and exits. A real run prints the same diff +
    ETA and waits for confirmation before the first write. Deletion of orphans is
    a SEPARATE, also-gated mode (--gc), never part of a normal update.

Usage:
    python update_dataset.py                 # fetch, diff, confirm, converge, commit, repack
    python update_dataset.py --json PATH      # use a manual download instead of fetching
    python update_dataset.py --dry-run        # fetch source + report; no dataset writes
    python update_dataset.py --pace 20        # seconds between downloads (default 15)
    python update_dataset.py --device cuda     # docling device for the convert stage
    python update_dataset.py --refetch-unconverted  # re-download raw files stuck without markdown
    python update_dataset.py --fetch-missing-raw    # download raw files absent from disk (e.g. withheld from the release)
    python update_dataset.py --gc             # separate: report + confirm + delete orphans
    python update_dataset.py --gc --dry-run   # orphan report only
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from collections import deque
from pathlib import Path

from tqdm import tqdm

import ema_cookies
import pipeline_utils as pu

# Stage modules — imported lazily inside the functions that need their heavy deps
# (docling, spaCy, pyarrow), so --dry-run / --gc stay fast and dependency-light.
import s1_build_raw_files as s1

EMA_JSON_URL = (
    "https://www.ema.europa.eu/en/documents/report/"
    "documents-output-json-report_en.json"
)

CATALOG_DIR = Path(pu.DEFAULT_CATALOG_DIR)            # 00_catalog
CATALOG_JSONL = CATALOG_DIR / pu.CATALOG_JSONL_NAME
CATALOG_META = CATALOG_DIR / pu.CATALOG_META_NAME

# Per-doc artifact dirs, keyed by stage. Mirrors the stage modules' own constants;
# kept here so --gc can scan them without importing the heavy stage modules.
RAW_DIR = Path("01_raw_files")
DOCLING_DIR = Path("02_docling_markdown")
SECTIONS_DIR = Path("03_sections")
CLEAN_DIR = Path("03p_clean_markdown")
SENTENCES_DIR = Path("04_sentences")

# Ordered stage-name -> dir. The single spine of both the coverage report and
# --gc, so the two directory scans can never drift apart.
COVERAGE_DIRS = {
    "01_raw_files": RAW_DIR,
    "02_docling_markdown": DOCLING_DIR,
    "03_sections": SECTIONS_DIR,
    "03p_clean_markdown": CLEAN_DIR,
    "04_sentences": SENTENCES_DIR,
}
GC_DIRS = list(COVERAGE_DIRS.values())

LOG_DIR = Path("logs")


# --------------------------------------------------------------------------- #
# Source acquisition
# --------------------------------------------------------------------------- #

def acquire_source(json_arg: str | None) -> Path:
    """Return a path to the EMA source JSON: the --json file, or a fresh fetch.

    The fetch is VALIDATE-BEFORE-SWAP: bytes land in a temp file, are checked to
    be the real catalog JSON (not a redirect/CAPTCHA/interstitial), and only then
    os.replace into place. A bad fetch therefore can NEVER clobber a known-good
    local source — the existing file is left untouched.

    The JSON report endpoint is behind the SAME ema_sg antibot gate as the
    document downloads (verified live: cookieless → 401 text/html, with a fresh
    ema_sg → 200 application/json), so the opener is seeded with the browser's
    clearance cookie exactly like converge(), and a 401/403 runs the shared
    re-solve ladder (auto-reharvest → prompt) instead of dead-ending. The --json
    manual download stays the escape hatch and is surfaced at the prompt.
    """
    if json_arg:
        p = Path(json_arg)
        if not p.is_file():
            sys.exit(f"ERROR: --json path not found: {p}")
        print(f"Using provided source JSON: {p}")
        return p

    dest = Path("documents_all_en_only_en.json")
    tmp = dest.with_suffix(dest.suffix + ".tmp")
    print(f"Fetching EMA catalog JSON from:\n  {EMA_JSON_URL}")

    def bail(reason: str) -> None:
        tmp.unlink(missing_ok=True)
        kept = (f"Existing {dest} left untouched.\n" if dest.is_file() else "")
        sys.exit(
            f"ERROR: the fetched response is not the EMA catalog JSON.\n"
            f"  {reason}\n"
            f"{kept}"
            f"Download it in your browser from\n  {EMA_JSON_URL}\n"
            f"and re-run with:  python update_dataset.py --json <path>"
        )

    # The JSON report endpoint sits behind the SAME ema_sg antibot gate as the
    # document downloads — verified live: a cookieless fetch gets 401 text/html,
    # the very same request carrying a fresh ema_sg gets 200 application/json. So
    # seed the opener with the browser's clearance cookie exactly like converge()
    # does, and on a 401/403 run the same re-solve ladder (auto-reharvest a
    # fresher cookie → prompt to solve in-browser). A --json manual download stays
    # the escape hatch, and is surfaced at the prompt.
    clearance = ema_cookies.ClearanceSession.from_browser()
    clearance.announce(write=print)
    opener = s1.make_opener(clearance.cookie_jar)

    req = urllib.request.Request(EMA_JSON_URL, headers=s1.BROWSER_HEADERS)
    while True:
        try:
            with opener.open(req, timeout=120) as resp:
                final_url = resp.geturl()
                ctype = (resp.headers.get("Content-Type") or "").lower()
                encoding = (resp.headers.get("Content-Encoding") or "").lower()
                raw = resp.read()
            break
        except urllib.error.HTTPError as e:
            # 401 (no cookie) / 403 (stale cookie) is the antibot gate, same as on
            # document fetches — route it to the challenge ladder, not to bail.
            if e.code in (401, 403):
                challenge = ema_cookies.ChallengeRequired(
                    ema_cookies.opener_clearance_value(opener), status=e.code
                )
                print(f"\nEMA returned {e.code} on the catalog JSON endpoint — it's "
                      "behind the same antibot gate as the documents.")
                print("Alternatively, download the JSON in your browser and re-run "
                      "with:  python update_dataset.py --json <path>")
                result = clearance.recover(
                    challenge,
                    challenge_url=EMA_JSON_URL,
                    write=print,
                )
                if result.action is ema_cookies.ChallengeAction.STOP:
                    sys.exit("Quit at the challenge prompt — no source fetched. "
                             "Rerun later, or use --json <path> with a manual "
                             "browser download.")
                continue  # RETRY reseeded the same jar; SKIP is impossible here
            bail(f"fetch failed: HTTP {e.code}")
        except Exception as e:  # noqa: BLE001 — any transport failure → actionable
            bail(f"fetch failed: {e}")

    # --- validation cascade (all must pass before we touch the real file) --- #
    # 1. redirected away from the JSON endpoint → gated/bounced to a landing page.
    if final_url != EMA_JSON_URL:
        bail(f"server redirected to {final_url} (expected the JSON endpoint).")
    # 2. wrong content-type → almost always an HTML interstitial/CAPTCHA.
    if "json" not in ctype:
        bail(f"Content-Type was '{ctype or 'unset'}', not JSON.")
    # 3. inflate if the server gzipped the body (urllib does not auto-inflate).
    if encoding == "gzip":
        import gzip
        try:
            raw = gzip.decompress(raw)
        except OSError as e:
            bail(f"Content-Encoding was gzip but the body would not inflate: {e}.")
    elif encoding and encoding not in ("identity",):
        bail(f"unsupported Content-Encoding '{encoding}'.")
    # 4. body must parse as JSON with a `data` list (the catalog shape). EMA has
    #    intermittently shipped INVALID JSON (records separated by whitespace with
    #    the comma missing), so parse STRICT-FIRST then fall back to the shared
    #    comma repair — a no-op on a valid body. We still write the ORIGINAL bytes
    #    to disk (honest provenance: source_sha256 matches what EMA served); every
    #    consumer reads through the same repair-on-read in pipeline_utils.
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as e:
        bail(f"body did not decode as UTF-8: {e}.")
    try:
        doc = json.loads(text)
    except ValueError:
        try:
            doc = json.loads(pu.repair_catalog_json(text))
        except ValueError as e:
            bail(f"body did not parse as JSON even after comma repair: {e}.")
    if not isinstance(doc, dict) or not isinstance(doc.get("data"), list):
        bail("parsed JSON has no 'data' array (not the catalog shape).")
    # 5. plausibility floor: the real catalog is tens of thousands of rows. A
    #    handful means a stub/error payload, not the corpus.
    n_rows = len(doc["data"])
    if n_rows < 1000:
        bail(f"only {n_rows:,} rows in 'data' (implausibly small for the catalog).")

    # All checks passed — now (and only now) atomically place the file.
    with open(tmp, "wb") as f:
        f.write(raw)
    os.replace(tmp, dest)
    print(f"  fetched → {dest} ({dest.stat().st_size:,} bytes, {n_rows:,} rows)")
    return dest


# --------------------------------------------------------------------------- #
# Diff (pure reads — this is also the dry-run body)
# --------------------------------------------------------------------------- #

def load_old_hashes() -> set[str]:
    """row_hash set from the current committed catalog (empty if none yet)."""
    if not CATALOG_JSONL.is_file():
        return set()
    hashes = set()
    with open(CATALOG_JSONL, encoding="utf-8") as f:
        for line in f:
            hashes.add(json.loads(line)[pu.ROW_HASH_KEY])
    return hashes


def hash_new_rows(source: Path) -> tuple[dict[str, dict], set[str]]:
    """Return ({row_hash: row}, set_of_hashes) for the new source JSON.

    row_hash is computed exactly as s0_build_catalog will compute it (same shared
    pu.row_hash over the row WITHOUT a row_hash key), so the in-memory diff is
    guaranteed to agree with what the catalog commit later writes.
    """
    by_hash: dict[str, dict] = {}
    for row in pu.iter_catalog_rows(source):
        # Defensive: a source row should never carry row_hash, but strip it so the
        # hash input matches the reproduction contract regardless.
        clean = {k: v for k, v in row.items() if k != pu.ROW_HASH_KEY}
        h = pu.row_hash(clean)
        by_hash[h] = {pu.ROW_HASH_KEY: h, **clean}
    return by_hash, set(by_hash)


def source_unchanged(source: Path) -> bool:
    """True if the source is byte-identical to the one the current catalog was
    built from (compare full-file sha256 to the meta's source_sha256). A cheap
    early-out; rarely hits because EMA's meta.timestamp is volatile."""
    if not CATALOG_META.is_file():
        return False
    try:
        recorded = json.loads(CATALOG_META.read_text())["source_sha256"]
    except (KeyError, ValueError, OSError):
        return False
    return pu.file_sha256(source) == recorded


def fmt_eta(seconds: float) -> str:
    """Human ETA: '~4h12m', '~37m', '~45s'."""
    seconds = int(seconds)
    if seconds < 90:
        return f"~{seconds}s"
    m, _ = divmod(seconds, 60)
    if m < 90:
        return f"~{m}m"
    h, m = divmod(m, 60)
    return f"~{h}h{m:02d}m"


def report_diff(to_process: set[str], disappeared: set[str],
                unchanged: set[str]) -> None:
    """The pure catalog set-algebra (no action verbs — the Plan block owns those)."""
    print("\nCatalog diff (new source vs committed catalog):")
    print(f"  {len(to_process):>7,} new / changed")
    print(f"  {len(unchanged):>7,} unchanged")
    print(f"  {len(disappeared):>7,} disappeared  → orphaned artifacts (kept; --gc to remove)")


# --------------------------------------------------------------------------- #
# Coverage scan (disk-vs-catalog — the partial-state detector)
# --------------------------------------------------------------------------- #

def _dir_stems(d: Path) -> set[str]:
    """Row-hash stems present in a stage dir (one scan, .tmp excluded).

    Shared by the coverage report and --gc so the two never drift. Returns an
    empty set for a dir that doesn't exist yet.
    """
    if not d.is_dir():
        return set()
    return {p.stem for p in d.iterdir() if p.is_file() and p.suffix != ".tmp"}


def scan_coverage(expected: set[str]) -> dict[str, set[str]]:
    """Per-stage set of expected row_hashes MISSING from disk.

    `expected` is the set of catalog hashes that should have artifacts (the new
    catalog = to_process | unchanged). One iterdir per stage dir, then set algebra
    — no per-row globbing (01_raw_files/ has ~68k files; a glob per row hangs).
    Returns {stage_name: missing_set}; the present count is len(expected) - missing.
    """
    return {name: expected - _dir_stems(d) for name, d in COVERAGE_DIRS.items()}


def _raw_ext_map() -> dict[str, str]:
    """{row_hash: lowercased extension} for every raw file (one iterdir of 01_raw_files/).

    A separate scan from _dir_stems so the shared coverage/gc spine stays untouched;
    an extra ~70k-entry iterdir is milliseconds. Used to detect unsupported formats.
    """
    if not RAW_DIR.is_dir():
        return {}
    return {p.stem: p.suffix.lower().lstrip(".") for p in RAW_DIR.iterdir()
            if p.is_file() and p.suffix != ".tmp"}


def unsupported_format_rows(expected: set[str], raw_ext: dict[str, str]) -> set[str]:
    """Expected rows whose raw file is present but in a format docling can't convert.

    These are TERMINAL: convert_one returns "unsupported", so they never get an .md,
    and with no .md they never get sections / clean-md / sentences either. Excluding
    them up front keeps the plan + coverage honest — otherwise they show as
    permanently "missing" in every downstream stage (inflating the 02→04 gaps) and
    sit in the heal bucket re-attempt-then-skipping every run.

    Scoped to unsupported FORMAT only — the one exclusion knowable with certainty
    from disk. Dead-URL / 404 rows aren't detectable here and stay in the plan (they
    genuinely re-attempt each run). SUPPORTED_EXTS is imported from s2 so there's a
    single source of truth for which formats convert.
    """
    from s2_build_docling_markdown import SUPPORTED_EXTS
    return {h for h in expected
            if h in raw_ext and raw_ext[h] not in SUPPORTED_EXTS}


def report_coverage(unchanged: set[str], missing_by_stage: dict[str, set[str]],
                    heal: set[str], unsupported: set[str]) -> None:
    """Per-stage coverage of the UNCHANGED rows only — the rows that are supposed
    to already be fully built. New/changed rows are deliberately excluded: their
    missing artifacts aren't gaps, they're just new work (reported in the Plan).

    Scoping to `unchanged` is what makes this an honest partial-state detector: a
    deleted pile of 04_sentences parquets shows here as missing, instead of the
    diff blandly asserting `unchanged → already on disk`.

    `unsupported` rows (raw present, format docling can't convert) are peeled off
    at the docling stage and excluded from it AND every stage below — like an
    exclusion branch in a review flowchart. Without this they'd read as permanent
    "missing" in 02→04, when in fact no markdown (and so no downstream artifact) is
    possible for them at all.
    """
    print(f"\nCoverage of the {len(unchanged):,} unchanged rows (should already be built):")
    # Stages at/after docling can't produce output for unsupported-format rows, so
    # both their present count and their eligible denominator drop those rows.
    excluded_at = {"02_docling_markdown", "03_sections", "03p_clean_markdown",
                   "04_sentences"}
    unsup_unchanged = unsupported & unchanged
    for name, missing_all in missing_by_stage.items():
        drop = unsup_unchanged if name in excluded_at else set()
        eligible = len(unchanged) - len(drop)
        missing = (missing_all & unchanged) - drop
        present = eligible - len(missing)
        # A raw file missing while its markdown exists is not a gap in the text
        # levels: the release withholds some raw files on purpose, and a user may
        # delete them to save disk. Flag only raw files missing WITHOUT markdown.
        if name == "01_raw_files":
            raw_only = missing - missing_by_stage["02_docling_markdown"]
            flagged = missing - raw_only
        else:
            raw_only, flagged = set(), missing
        flag = "  ← partial state" if flagged else ""
        denom = f" (of {eligible:,} eligible)" if drop else ""
        print(f"  {name:<20} {present:>7,} present  {len(missing):>7,} missing{denom}{flag}")
        if raw_only:
            print(f"      └─→ {len(raw_only):,} of these have their text levels (raw file "
                  f"withheld from the release or deleted); --fetch-missing-raw "
                  f"downloads them")
        if name == "02_docling_markdown" and unsup_unchanged:
            print(f"      └─→ {len(unsup_unchanged):,} excluded: unsupported raw "
                  f"format — no markdown possible, dropped from stages below")
    if heal:
        print(f"  → {len(heal):,} of these are missing a downstream artifact.")


def report_plan(to_process: set[str], work: set[str], need_download: set[str],
                local_work: set[str], pace: float, unsupported: set[str],
                fetch_raw: set[str] | None = None) -> None:
    """The action summary — DISK-DERIVED, so already-built rows aren't counted as work.

    `work` is every new-catalog row missing a downstream artifact; it splits into
    `need_download` (also missing raw+markdown → a real paced fetch) and
    `local_work` (recompute from artifacts already on disk → no network). The
    new/changed catalog count is shown alongside how many of those are ALREADY
    processed (banked by an earlier interrupted run), so the headline can never
    overstate the work.

    `unsupported` (raw present, format docling can't convert) is already subtracted
    from work/need_download/local_work by the caller; it's passed in only to report
    the exclusion as its own line so the counts add up transparently.
    """
    already = len(to_process - work - unsupported)
    print("\nPlan:")
    print(f"  {len(to_process):>7,} new / changed   "
          f"({already:,} already processed, {len(to_process & work):,} still to do)")
    print(f"  {len(need_download):>7,} need a fetch    → paced network work, "
          f"ETA {fmt_eta(len(need_download) * pace)} at {pace:g}s/doc")
    if fetch_raw:
        print(f"           (incl. {len(fetch_raw):,} raw file(s) only → --fetch-missing-raw: "
              f"text levels already on disk, not rebuilt)")
    print(f"  {len(local_work):>7,} local recompute → from artifacts already on disk")
    if unsupported:
        print(f"  {len(unsupported):>7,} excluded        → unsupported raw format, "
              f"no markdown possible (not counted as work)")
    print("                    (absent downstream artifacts: likely genuinely-empty")
    print("                     output or 404/no_url —")
    print("                     these re-attempt then skip every run; that's expected)")


# --------------------------------------------------------------------------- #
# Per-doc converge loop
# --------------------------------------------------------------------------- #

def converge(rows: list[dict], catalog: dict, pace: float,
             device: str, n_download: int, num_threads: int = 4,
             window_count: int = 8, floor: float = 3.0,
             refetch: set[str] | None = None,
             fetch_raw: set[str] | None = None) -> dict:
    """Drive each pending row download → convert → sections → clean md → sentences.

    `rows` is ordered downloads-first: rows[:n_download] are the new/changed rows
    (the paced network bucket), rows[n_download:] are the local-only heal rows.
    The loop runs TWO phased progress bars on that boundary — one for each bucket —
    so the slow paced phase and the fast local phase read as distinct work.

    `refetch` (the --refetch-unconverted set) are row_hashes whose raw file is
    PRESENT but has no markdown — usually a corrupt download that convert-fails
    every run. Normally a present raw file short-circuits the fetch; for these we
    FORCE a re-download (atomic os.replace clobbers the bad bytes; same URL → same
    extension → same filename, so it overwrites in place) so the retry gets fresh
    bytes instead of re-failing on the old ones. Empty unless the flag is set.

    `fetch_raw` (the --fetch-missing-raw set) are row_hashes whose raw file is
    ABSENT from disk although their markdown may exist — e.g. a document type
    whose original files were withheld from the public release. Normally an
    existing markdown means no fetch at all; for these we download the raw file
    anyway. The text stages below are idempotent, so existing artifacts are left
    untouched. Empty unless the flag is set.

    Holds three long-lived handles (opener, docling converter, senter nlp); the
    sections model is already resident from importing prose_filters. Every stage
    is atomic + idempotent (skips if its output exists), so a Ctrl-C / crash
    mid-loop just resumes on the next run.

    Returns (counts, stopped_early). stopped_early is True only when the loop bailed
    on the consecutive rate-limit ceiling — an INTENTIONAL early stop that must NOT
    commit the catalog (a half-converged state is not the recorded state). Per-doc
    failures (bad PDFs, 404s, convert fails) are expected and do NOT set it: they
    re-attempt-then-skip every run, so a completed-with-failures run still commits.
    """
    # Heavy imports deferred to here so dry-run / gc never pay for them.
    import s2_build_docling_markdown as s2
    import s3_build_sections as s3
    import s3p_build_clean_markdown as s3p
    import s4_build_sentences as s4
    from prose_filters import build_records_batch, record_to_clean_markdown
    from sentence_filters import load_nlp

    for d in (RAW_DIR, DOCLING_DIR, SECTIONS_DIR, CLEAN_DIR, SENTENCES_DIR, LOG_DIR):
        d.mkdir(parents=True, exist_ok=True)

    # One long-lived clearance session owns the mutable cookie jar. Recovery
    # reseeds that same object, so the opener immediately uses the refreshed value.
    clearance = ema_cookies.ClearanceSession.from_browser()
    clearance.announce(write=print)
    opener = s1.make_opener(clearance.cookie_jar)
    print("Loading sentence segmenter...")
    sentence_nlp = load_nlp()

    # Resolve "auto" → concrete accelerator ONCE, up front, and announce it — so
    # the maintainer sees whether a GPU/MPS was found before the (slow on CPU)
    # convert work begins, not buried in a lazy log line later.
    device = s2.pick_device(device)
    print(f"Convert device: {device}")

    # The supervisor starts its child lazily, only for a missing supported document.
    converter = s2.ConverterProcess(device=device, num_threads=num_threads)

    refetch = refetch or set()
    fetch_raw = fetch_raw or set()

    counts = {"ok": 0, "no_url": 0, "404": 0, "convert_skip": 0,
              "convert_fail": 0, "download_fail": 0, "no_section": 0,
              "refetched": 0, "raw_fetched": 0}
    failures: list[dict] = []
    consecutive_cooldowns = 0
    stopped_early = False
    # SLIDING-WINDOW pacing state. `fetch_times` holds the monotonic timestamps of
    # recent real fetches; the window spans window_count fetches over
    # (window_count * pace) seconds, so the SUSTAINED rate still pins to 1/pace —
    # identical long-run budget to strict deadline pacing. What the window adds is
    # give: a slow convert (say 60s) banks idle time, letting the next few quick
    # docs fire back-to-back (down to the `floor`) to catch up, instead of each
    # quick doc being throttled to the full pace even though the window has room.
    # The `floor` (min seconds between any two fetches) stops that catch-up from
    # becoming a rapid-fire burst — bunching looks bot-like and spends the
    # cumulative budget in spikes, which the steady glide exists to avoid.
    window_span = window_count * pace
    fetch_times: deque[float] = deque(maxlen=window_count)

    # Two phased bars on the downloads-first boundary: rows[:n_download] are the
    # paced network bucket, the rest are local-only heals. We open the heal bar
    # only once i actually crosses the boundary, so a download-only or heal-only
    # run shows a single relevant bar rather than an empty one.
    n_heal = len(rows) - n_download
    bar = (tqdm(total=n_download, unit="doc", desc="Download+process")
           if n_download else None)
    heal_bar_opened = False
    i = 0
    try:
        while i < len(rows):
            # Swap to the heal bar at the boundary (download bucket exhausted).
            if i >= n_download and not heal_bar_opened:
                if bar is not None:
                    bar.close()
                bar = (tqdm(total=n_heal, unit="doc", desc="Reprocess/heal")
                       if n_heal else None)
                heal_bar_opened = True
            row = rows[i]
            rh = row[pu.ROW_HASH_KEY]
            try:
                md_dest = DOCLING_DIR / f"{rh}.md"

                # --- 1. download (the paced, rate-limited step) -------------- #
                # Only fetch if we actually need the raw file: i.e. its docling
                # markdown does NOT already exist (if md exists, downstream
                # recovery needs no raw file at all → no network, no pacing).
                # md_dest.exists() is checked FIRST so a heal run (tens of
                # thousands of rows whose markdown is already present) never
                # globs the ~68k-file raw store per row — existing_path() is only
                # reached for rows actually missing their markdown.
                raw_path = None
                force_refetch = rh in refetch and not md_dest.exists()
                # --fetch-missing-raw: want the raw file even if markdown exists.
                want_raw = rh in fetch_raw
                if (not md_dest.exists() or want_raw) and not force_refetch:
                    raw_path = s1.existing_path(rh)
                if raw_path is None and (not md_dest.exists() or want_raw):
                    # SLIDING-WINDOW pacing (see fetch_times init above). Two gates,
                    # take the longer wait:
                    #   1. FLOOR — never fetch within `floor` seconds of the last
                    #      fetch, so a window with room can't rapid-fire.
                    #   2. WINDOW — if the last window_count fetches all fall inside
                    #      the last window_span seconds, wait until the OLDEST one
                    #      ages out. This caps the sustained rate at 1/pace while
                    #      letting a slow convert's banked idle time absorb the wait.
                    now = time.monotonic()
                    wait = 0.0
                    if fetch_times:
                        wait = max(wait, floor - (now - fetch_times[-1]))
                    if len(fetch_times) == window_count:
                        wait = max(wait, window_span - (now - fetch_times[0]))
                    if wait > 0:
                        time.sleep(wait)
                    status, _ = s1.download_one(row, opener)
                    consecutive_cooldowns = 0
                    if status == "no_url":
                        # No network request was made (row had no usable URL), so
                        # don't record it in the window — nothing to pace against.
                        counts["no_url"] += 1
                        _advance(bar)
                        i += 1
                        continue
                    # A real request hit the server (ok or 404) → record it in the
                    # window so it counts toward the rate. 404 counts: it's a live hit.
                    fetch_times.append(time.monotonic())
                    if status == "404":
                        counts["404"] += 1
                        _advance(bar)
                        i += 1
                        continue
                    if force_refetch:
                        # Fresh bytes landed. os.replace only clobbers the SAME
                        # filename; if the current URL yields a different extension
                        # than the stale file, download_one wrote {rh}.{newext} and
                        # left {rh}.{oldext} orphaned — two raws for one row_hash,
                        # and existing_path() would then pick one arbitrarily. Keep
                        # only the just-written file (newest mtime) and delete any
                        # other {rh}.* so exactly one raw remains for this row.
                        raws = sorted(RAW_DIR.glob(f"{rh}.*"),
                                      key=lambda p: p.stat().st_mtime, reverse=True)
                        for stale in raws[1:]:
                            stale.unlink(missing_ok=True)
                        counts["refetched"] += 1
                    if want_raw:
                        counts["raw_fetched"] += 1
                    raw_path = s1.existing_path(rh)

                # --- 2. convert → 02_docling_markdown/{rh}.md ---------------- #
                # Short-circuit if the markdown already exists, so a pure
                # downstream-recovery run never constructs the converter.
                if md_dest.exists():
                    md_path = md_dest
                else:
                    cstatus, md_path, cerr = s2.convert_one(raw_path, converter)
                    if cstatus == "unsupported":
                        counts["convert_skip"] += 1
                        _advance(bar)
                        i += 1
                        continue
                    if cstatus == "failed":
                        counts["convert_fail"] += 1
                        failures.append({"row_hash": rh, "stage": "convert", "error": cerr})
                        _advance(bar)
                        i += 1
                        continue
                    # "ok" → md_path is valid

                # --- 3. sections → 03_sections/{rh}.json --------------------- #
                sections_path = SECTIONS_DIR / f"{rh}.json"
                if not sections_path.exists():
                    md_text = Path(md_path).read_text(encoding="utf-8")
                    records, _failed = build_records_batch(
                        {rh: md_text}, {rh: row.get("type")}
                    )
                    record = records.get(rh)
                    if record is None:
                        counts["no_section"] += 1
                        failures.append({"row_hash": rh, "stage": "sections",
                                         "error": "no record (empty or over max_length)"})
                        _advance(bar)
                        i += 1
                        continue
                    s3.write_record(rh, record)
                    # --- 4. clean markdown → 03p_clean_markdown/{rh}.md ------ #
                    s3p.write_markdown(rh, record_to_clean_markdown(record))
                else:
                    # Sections already exist; ensure the clean-md projection does too.
                    if not (CLEAN_DIR / f"{rh}.md").exists():
                        record = json.loads(sections_path.read_text(encoding="utf-8"))
                        s3p.write_markdown(rh, record_to_clean_markdown(record))

                # --- 5. sentences → 04_sentences/{rh}.parquet ---------------- #
                if not (SENTENCES_DIR / f"{rh}.parquet").exists():
                    for _ in s4.build_parquets([sections_path], sentence_nlp, catalog):
                        pass  # generator drives the per-doc write; exhaust it

                counts["ok"] += 1
                _advance(bar)
                i += 1

            except s1.RateLimited as rl:
                consecutive_cooldowns += 1
                if consecutive_cooldowns > s1.MAX_TRIP_COOLDOWNS:
                    tqdm.write(f"  {consecutive_cooldowns} consecutive rate-limit trips "
                               "— stopping. Rerun later to resume (IP may be flagged).")
                    stopped_early = True
                    break
                s1._sleep_cooldown(rl.retry_after, bar, status=rl.status)
                # do NOT advance i — retry the same row after cooldown
            except ema_cookies.ChallengeRequired as challenge:
                result = clearance.recover(
                    challenge,
                    challenge_url=row.get("document_url"),
                    confirm_gate=lambda: s1.confirm_gate(
                        rows, i, n_download, opener
                    ),
                    write=tqdm.write,
                    clear_progress=bar.clear if bar is not None else None,
                )
                if result.action is ema_cookies.ChallengeAction.RETRY:
                    continue  # retry rows[i] with the reseeded jar
                if result.action is ema_cookies.ChallengeAction.SKIP:
                    counts["download_fail"] += 1
                    failures.append({
                        "row_hash": rh,
                        "stage": "download",
                        "error": result.reason or str(challenge),
                    })
                    _advance(bar)
                    i += 1
                    continue

                tqdm.write("  Quit at the challenge prompt — stopping. "
                           "Rerun later to resume.")
                stopped_early = True
                break
            except KeyboardInterrupt:
                if bar is not None:
                    bar.close()
                print(f"\nInterrupted after {counts['ok']:,} docs this run. "
                      "Rerun to resume; nothing was committed.")
                _write_failures(failures)
                raise
            except Exception as e:  # noqa: BLE001 — one bad doc never halts the run
                counts["download_fail"] += 1
                failures.append({"row_hash": rh, "stage": "loop", "error": str(e)})
                tqdm.write(f"  FAIL {rh}: {e}")
                consecutive_cooldowns = 0
                _advance(bar)
                i += 1
    finally:
        converter.close()
        if bar is not None:
            bar.close()

    _write_failures(failures)
    return counts, stopped_early


def _advance(bar: "tqdm | None") -> None:
    if bar is not None:
        bar.update(1)


def _write_failures(failures: list[dict]) -> None:
    if not failures:
        return
    LOG_DIR.mkdir(exist_ok=True)
    path = LOG_DIR / "update_failures.json"
    with open(path, "w", encoding="utf-8") as f:
        json.dump(failures, f, indent=2)
    print(f"  {len(failures)} per-doc failures logged → {path}")


# --------------------------------------------------------------------------- #
# Commit + repack
# --------------------------------------------------------------------------- #

def commit_catalog(source: Path) -> None:
    """The single commit point: atomically swap the catalog + place source + hashes."""
    import s0_build_catalog as s0
    print("\nCommitting catalog (atomic swap)...")
    meta = s0.build_catalog(source, CATALOG_DIR)
    print(f"  catalog committed: {meta['rows_written']:,} rows")


def repack() -> None:
    """Final flush: repack the per-doc parquets into the shippable file.

    The packer is catalog-filtered, so any orphan parquets (disappeared rows) are
    automatically excluded from the shipped file. It self-detects staleness
    (source_count changed) and repacks.
    """
    import s4p_build_packed_sentences as s4p
    print("Repacking sentence parquet...")
    sources = s4p.find_sources()
    stale, reason = s4p.is_stale(sources)
    if not stale:
        print(f"  packed file up to date ({reason}); skipping")
        return
    s4p.pack(sources)
    print(f"  repacked ({reason})")


# --------------------------------------------------------------------------- #
# GC (separate, gated)
# --------------------------------------------------------------------------- #

def run_gc(dry_run: bool) -> None:
    """Report (and, unless dry-run + confirmed, delete) artifacts whose stem is not
    in the CURRENT committed catalog. Safe to run anytime — incl. after a failed
    update — to restore 'disk matches catalog exactly'."""
    if not CATALOG_JSONL.is_file():
        sys.exit(f"ERROR: {CATALOG_JSONL} not found — nothing to GC against.")
    keep = load_old_hashes()
    print(f"Current catalog has {len(keep):,} row hashes.\n")

    plan: list[tuple[Path, int]] = []  # (orphan_file, size)
    for d in GC_DIRS:
        if not d.is_dir():
            continue
        dir_orphans = [p for p in d.iterdir()
                       if p.is_file() and p.suffix != ".tmp" and p.stem not in keep]
        size = sum(p.stat().st_size for p in dir_orphans)
        plan.extend((p, p.stat().st_size) for p in dir_orphans)
        print(f"  {d}/: {len(dir_orphans):,} orphan files ({_fmt_bytes(size)})")

    total = len(plan)
    total_bytes = sum(s for _, s in plan)
    if total == 0:
        print("\nNo orphans — disk already matches the catalog.")
        return
    print(f"\nTotal: {total:,} orphan files, {_fmt_bytes(total_bytes)}.")
    print("(NOTE: in-progress downloads from a PAUSED update also look like orphans.)")

    if dry_run:
        print("Dry-run — nothing deleted.")
        return
    if input(f"Delete these {total:,} files? [y/N] ").strip().lower() != "y":
        print("Aborted — nothing deleted.")
        return
    for p, _ in plan:
        p.unlink(missing_ok=True)
    print(f"Deleted {total:,} orphan files.")


def _fmt_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.1f}{unit}" if unit != "B" else f"{int(n)}B"
        n /= 1024
    return f"{n:.1f}GB"


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #

def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--json", default=None,
                        help="Use this source JSON instead of fetching from EMA")
    parser.add_argument("--dry-run", action="store_true",
                        help="Report the diff (or GC plan) without modifying "
                             "dataset artifacts")
    parser.add_argument("--pace", type=float, default=s1.PACE_SECONDS,
                        help=f"Sustained seconds/download — the sliding-window "
                             f"average (default {s1.PACE_SECONDS:g})")
    parser.add_argument("--pace-window-count", type=int, default=8,
                        help="Sliding-window size in fetches (default 8). The "
                             "window spans count×pace seconds, so the sustained "
                             "rate stays 1/pace; a larger count gives slow converts "
                             "more room to let quick docs catch up.")
    parser.add_argument("--pace-floor", type=float, default=3.0,
                        help="Minimum seconds between any two fetches (default 3), "
                             "so window catch-up can't become a rapid-fire burst.")
    parser.add_argument("--device", default="auto",
                        help="Docling device for the convert stage "
                             "(auto/cpu/cuda/mps; auto picks cuda→mps→cpu)")
    parser.add_argument("--threads", type=int, default=4,
                        help="CPU threads for docling inference in the convert "
                             "stage (default 4; speed only, never changes output). "
                             "The updater converts single-process, so this can be "
                             "raised toward your physical-core count.")
    parser.add_argument("--refetch-unconverted", action="store_true",
                        help="Re-download raw files that are present on disk but "
                             "have no markdown (usually a corrupt download that "
                             "convert-fails every run). Forces fresh bytes from "
                             "source and moves them into the paced download bucket. "
                             "Off by default.")
    parser.add_argument("--fetch-missing-raw", action="store_true",
                        help="Also download raw files (Level 1) that are absent "
                             "from disk even when their text levels exist, e.g. "
                             "document types whose original files are withheld "
                             "from the public release. Existing text artifacts "
                             "are not rebuilt. Paced like any download; off by "
                             "default.")
    parser.add_argument("--gc", action="store_true",
                        help="Separate mode: report + confirm + delete orphan artifacts")
    args = parser.parse_args()

    if args.gc:
        run_gc(dry_run=args.dry_run)
        return

    source = acquire_source(args.json)

    print("Hashing source rows + diffing against catalog...")
    new_by_hash, new_hashes = hash_new_rows(source)
    old_hashes = load_old_hashes()
    to_process = new_hashes - old_hashes
    disappeared = old_hashes - new_hashes
    unchanged = new_hashes & old_hashes

    report_diff(to_process, disappeared, unchanged)

    # Coverage scan: the partial-state detector. `unchanged` rows are asserted
    # on-disk by the set-algebra diff but never actually checked — so a deleted
    # pile of artifacts (e.g. 04_sentences parquets) hides as "skipped". Scan the
    # stage dirs and surface what's genuinely missing among the unchanged rows.
    missing_by_stage = scan_coverage(new_hashes)

    # WORK IS DISK-DERIVED, not catalog-derived. A new/changed row whose artifacts
    # were already built in an earlier interrupted run is NOT work — so the Plan
    # headline and the progress bars must come from a disk scan, not len(to_process).
    # work = any new-catalog row missing a downstream artifact (02..04). need_download
    # is the subset that also lacks raw+markdown (a real fetch); local_work is the
    # rest (recompute from artifacts already on disk, no network).
    downstream = ("02_docling_markdown", "03_sections",
                  "03p_clean_markdown", "04_sentences")
    work = set().union(*(missing_by_stage[s] for s in downstream))

    # Peel off rows whose raw file is a format docling can't convert. They're
    # TERMINAL (convert_one → "unsupported", never an .md, never anything below),
    # so counting them as work would inflate the plan + bars with rows that only
    # ever re-attempt-then-skip. Detectable with certainty from disk (raw ext);
    # dead-URL/404 rows aren't and stay in the plan.
    raw_ext = _raw_ext_map()
    unsupported = unsupported_format_rows(new_hashes, raw_ext)
    work -= unsupported

    refetch_unconverted = args.refetch_unconverted

    need_download = (work & missing_by_stage["01_raw_files"]
                     & missing_by_stage["02_docling_markdown"])
    local_work = work - need_download

    # --refetch-unconverted: rows whose raw file is PRESENT but has no markdown
    # (usually a corrupt download that convert-fails every run — a fresh fetch from
    # source fixes it). Off by default → empty set → every path below is unchanged.
    # These are exactly local_work rows still missing their md; enabling the flag
    # moves them from the local bucket into the PACED download bucket (they now hit
    # the network) and hands the set to converge() so it forces a re-fetch despite
    # the raw already existing.
    if refetch_unconverted:
        refetch = local_work & missing_by_stage["02_docling_markdown"]
        need_download = need_download | refetch
        local_work = local_work - refetch
    else:
        refetch = set()

    # --fetch-missing-raw: every catalog row with no raw file on disk that isn't
    # already being downloaded (in practice: raw absent, markdown present — a
    # release copy where some original files were withheld, or raws deleted to
    # save space). Off by default → empty set → every path below is unchanged.
    # Moves them into the PACED download bucket; converge() fetches the raw file
    # and leaves their existing text artifacts as they are.
    if args.fetch_missing_raw:
        fetch_raw = missing_by_stage["01_raw_files"] - need_download - unsupported
        need_download = need_download | fetch_raw
        local_work = local_work - fetch_raw
    else:
        fetch_raw = set()

    report_coverage(unchanged, missing_by_stage, work & unchanged, unsupported)
    report_plan(to_process, work, need_download, local_work, args.pace, unsupported,
                fetch_raw)
    if refetch:
        print(f"  {len(refetch):>7,} re-fetch        → --refetch-unconverted: raw "
              f"present but no markdown (corrupt download?), forcing fresh bytes")

    if args.dry_run:
        print("\nDry-run — dataset artifacts unchanged.")
        return

    # True no-op only: nothing to build on disk AND nothing disappeared AND the
    # source is byte-identical. The source_unchanged check lives HERE (not before
    # the scan) so a byte-identical re-run still heals a partial on-disk state.
    if not work and not fetch_raw and not disappeared and source_unchanged(source):
        print("\nSource unchanged and disk matches the catalog — nothing to do.")
        return

    if not work and not fetch_raw and not disappeared:
        print("\nCatalog already matches the source and disk is complete.")
        # Still (re)commit so the placed source + meta reflect this exact file.
        commit_catalog(source)
        repack()
        return

    if input("\nProceed? [y/N] ").strip().lower() != "y":
        print("Aborted — no writes.")
        return

    # DOWNLOADS FIRST: the paced, rate-limited, stoppable work (need_download) leads,
    # so an early bail (IP flagged) banks all network progress; local_work runs
    # afterward at full speed (and resumes on any later run regardless). Each bucket
    # is hash-sorted for determinism. len(need_download) is the bar boundary.
    ordered = sorted(need_download) + sorted(local_work)
    rows = [new_by_hash[h] for h in ordered]
    counts, stopped_early = converge(rows, new_by_hash, args.pace, args.device,
                                     len(need_download), num_threads=args.threads,
                                     window_count=args.pace_window_count,
                                     floor=args.pace_floor, refetch=refetch,
                                     fetch_raw=fetch_raw)
    print(f"\nConverge done: {counts}")

    # An intentional early stop (rate-limit ceiling) leaves a half-converged disk:
    # committing now would bake that partial state in as the recorded catalog,
    # violating the artifacts-first / catalog-swap-as-commit invariant. Bail WITHOUT
    # committing — the old catalog stays intact and the next run re-diffs and resumes.
    # (Per-doc failures don't reach here as stopped_early; they're expected and commit.)
    if stopped_early:
        print("\nStopped early on the rate-limit ceiling — catalog NOT committed. "
              "The old catalog is intact; rerun later to resume and commit.")
        return

    commit_catalog(source)
    repack()
    print("\nUpdate complete.")


if __name__ == "__main__":
    main()
