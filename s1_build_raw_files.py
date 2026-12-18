"""
Download raw EMA documents: catalog rows -> 01_raw_files/{row_hash}.{ext}.

This is the pre-stage of the pipeline (feeds docling convert -> sections -> ...).
Each catalog row's `document_url` is fetched and stored content-addressed by
`row_hash` (the identity spine — see pipeline_utils.py). Keying files
by row_hash means "what's pending" is a directory scan against the catalog: a row
is pending iff no 01_raw_files/{row_hash}.* exists. No manifests, resumable by
construction (Ctrl-C and rerun picks up where it left).

Two entry points share one core (download_one):
  - download_pending(): the full-corpus loop. Anyone can run this to mirror the
    whole catalog from scratch — it just takes patience (EMA rate-limits hard;
    see the PACING section). Resumable, paced, failures logged.
  - download_one(row, opener): fetch a single row. update_dataset.py
    imports THIS to download one doc, then run convert+sections+sentences on it,
    spreading downloads across the per-doc work instead of front-loading 68k.

Usage:
    uv run python s1_build_raw_files.py                 # download all pending
    uv run python s1_build_raw_files.py --limit 10      # first 10 pending (testing)
    uv run python s1_build_raw_files.py --pace 20       # override the steady glide (s)
    uv run python s1_build_raw_files.py --dry-run       # report pending count + exit
"""

import argparse
import json
import os
import random
import shutil
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from tqdm import tqdm

import ema_cookies

CATALOG_PATH = Path("00_catalog/catalog.jsonl")
OUTPUT_DIR = Path("01_raw_files")
LOG_DIR = Path("logs")

# Mirror the reference downloader's browser headers — EMA/CloudFront serves
# differently to obvious bots.
BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": (
        "text/html,application/xhtml+xml,application/xml;"
        "q=0.9,image/webp,*/*;q=0.8"
    ),
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "identity",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
}

# Status codes that mean "the rate limiter rejected us" (not a per-doc problem).
# EMA fronts documents with CloudFront over an EMA-origin token-bucket throttle;
# when it trips it returns 429. This is empirical: across every rate-limit probe
# we ran during development the trip was 429 — 37 trips, zero 403s.
#
# 403 is DELIBERATELY NOT HERE. At EMA a 403 is the ANTIBOT gate (stale/absent
# clearance cookie), NOT a rate limit — confirmed live: cookie present-but-stale →
# 403 with the antibot "Sorry/unavailable" page; a fresh cookie → 200. So 403 is
# routed to ChallengeRequired (re-solve/re-harvest) alongside 401, and only 429
# cools down. Don't re-add 403 here: an earlier "(and possibly 403)" guess was
# never observed, and folding it back in mislabels a dead cookie as rate limiting
# and burns cooldowns while the actual fix (re-solve) never runs.
#
# NOTE: we classify by STATUS CODE, not by body. EMA's error-page chrome carries a
# `<noscript><style>form.antibot{...}</style></noscript>` block on EVERY error page
# (verified: it's present on a genuine 404 too), so body markers like `form.antibot`
# do NOT distinguish an antibot challenge from any other error — don't sniff for them.
LIMIT_STATUSES = {429}

# ---------------------------------------------------------------------------
# PACING — steady glide tuned to the measured token-bucket behavior
# ---------------------------------------------------------------------------
# EMA documents are fronted by CloudFront, but the 429 is CloudFront relaying an
# EMA-origin "Sorry" page — i.e. an origin-side throttle, not a CloudFront WAF
# request-counter. Development probes characterized it as a TOKEN BUCKET:
#   - a large bucket (~80-90 tokens) accumulates while the IP is idle, so the
#     first burst after a rest sails through ~80-100 requests, then
#   - once drained, the bucket refills SLOWLY — roughly 1 token per ~10-15s.
#
# Strategy: a STEADY GLIDE at PACE_SECONDS, with NO opening burst. We deliberately
# leave the idle-accumulated bucket FULL and treat it as a shock absorber: gliding
# at/under the refill rate keeps the bucket near full, so jitter (a slightly-early
# request, a momentary dip in EMA's refill) draws the cushion down instead of
# tripping. Spending the ~80 free tokens up front would save ~minutes across a
# ~12-day run while forcing us to ride an empty bucket the whole rest of the way —
# not worth it. Rare trips that do happen are caught by the reactive handler below.
#
# 15s is the chosen glide. The probes bracket the refill rate at
# ~1 per 8-17s, so 15s is optimistic-but-forgiving: if we drift slightly fast, the
# buffer absorbs it for a long time and a 429 just triggers a cooldown — it does
# NOT thrash. Override per-run with --pace. At 15s, the full ~68k corpus is ~12
# days (this loop is the "mirror everything from scratch" path; the updater
# imports download_one directly and is paced by its own per-doc work, never this).
PACE_SECONDS = 15.0           # steady delay between successful requests
TRIP_COOLDOWN_SECONDS = 180   # after a 429, pause to let the bucket rebuild a cushion
MAX_TRIP_COOLDOWNS = 8        # give up after this many trips in a row (IP likely flagged)

DEFAULT_TIMEOUT = 300         # per-request timeout (large docs exist)


class RateLimited(Exception):
    """Raised by download_one when the rate limiter returns HTTP 429."""

    def __init__(self, status: int, retry_after: str | None):
        super().__init__(f"rate limited: HTTP {status}")
        self.status = status
        self.retry_after = retry_after


# Compatibility alias for callers that imported the exception from this stage.
ChallengeRequired = ema_cookies.ChallengeRequired


def extract_extension(url: str) -> str:
    """Extract a file extension from an EMA document URL.

    EMA URLs typically end `_en.pdf` / `_en.xlsx`, sometimes `_en.pdf-0`.
    Keep that convention, but accept only short ASCII alphanumeric suffixes.
    """
    name = urllib.parse.urlsplit(url).path.rsplit("/", 1)[-1]
    if "." not in name:
        return "bin"
    ext = (name.rsplit("_en.", 1)[-1] if "_en." in name
           else name.rpartition(".")[2]).split("-", 1)[0]
    return ext if len(ext) <= 10 and ext.isascii() and ext.isalnum() else "bin"


def make_opener(cookie_jar=None) -> urllib.request.OpenerDirector:
    """A urllib opener with our browser headers baked into every request.

    If `cookie_jar` (an http.cookiejar.CookieJar) is given, an HTTPCookieProcessor
    is installed so the EMA clearance cookie (ema_sg) rides on every request — the
    difference between a 401 and a 200 (see ema_cookies). The jar is mutable and
    held by reference, so the caller can re-seed it in place after a re-harvest and
    subsequent requests pick up the new cookie without rebuilding the opener.
    """
    handlers = []
    if cookie_jar is not None:
        handlers.append(urllib.request.HTTPCookieProcessor(cookie_jar))
    opener = urllib.request.build_opener(*handlers)
    opener.addheaders = list(BROWSER_HEADERS.items())
    return opener


def existing_path(row_hash: str) -> Path | None:
    """Return the stored raw file for a row_hash, if any (any extension).

    Per-doc convenience for the updater (one glob is cheap). The full-corpus loop
    does NOT call this per row — see done_stems(), which scans the directory once.
    """
    matches = [p for p in OUTPUT_DIR.glob(f"{row_hash}.*") if p.suffix != ".tmp"]
    return matches[0] if matches else None


def done_stems() -> set[str]:
    """Set of row_hashes already on disk — one directory scan, not a glob per row.

    01_raw_files/ holds tens of thousands of files; globbing per catalog row is
    O(n*m) and hangs. Scanning once into a set makes the pending diff O(n+m).
    """
    return {p.stem for p in OUTPUT_DIR.iterdir()
            if p.is_file() and p.suffix != ".tmp"}



def download_one(row: dict, opener: urllib.request.OpenerDirector,
                 timeout: float = DEFAULT_TIMEOUT) -> tuple[str, int]:
    """Fetch one catalog row's document into 01_raw_files/{row_hash}.{ext}.

    The single-doc core, importable by the updater. Returns (status, n_bytes):
      - ("ok", size)        wrote the file (atomic .tmp -> os.replace)
      - ("404", 0)          document doesn't exist at the URL (recorded, skipped)
      - ("no_url", 0)       row has no usable document_url
    Raises:
      - RateLimited         on 429 — the CALLER decides cooldown/rotation,
                            since that policy differs between full-corpus and
                            updater contexts. download_one stays mechanism-only.
      - ChallengeRequired   on 401/403 — the caller decides how to refresh the
                            browser clearance and whether to retry.
    Other HTTP/network errors propagate to the caller as the original exception.
    """
    rh = row["row_hash"]
    url = row.get("document_url")
    if not url or not url.startswith("http"):
        return "no_url", 0

    ext = extract_extension(url)
    dest = OUTPUT_DIR / f"{rh}.{ext}"
    tmp = dest.with_suffix(dest.suffix + ".tmp")
    dest.parent.mkdir(parents=True, exist_ok=True)

    req = urllib.request.Request(url, headers=BROWSER_HEADERS)
    try:
        with opener.open(req, timeout=timeout) as resp:
            encoding = (resp.headers.get("Content-Encoding") or "").strip().lower()
            if encoding not in ("", "identity"):
                raise RuntimeError(f"unsupported Content-Encoding '{encoding}'")
            content_type = (resp.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
            if (ext.lower() not in {"html", "htm", "xhtml"}
                    and content_type in {"text/html", "application/xhtml+xml"}):
                raise RuntimeError(f"unexpected HTML Content-Type '{content_type}'")
            with open(tmp, "wb") as f:
                shutil.copyfileobj(resp, f, length=64 * 1024)
                size = f.tell()
            if size == 0:
                raise RuntimeError("empty response body")
        os.replace(tmp, dest)
        return "ok", size
    except urllib.error.HTTPError as e:
        tmp.unlink(missing_ok=True)
        if e.code == 404:
            return "404", 0
        if e.code in (401, 403):
            # Missing/stale clearance needs cookie recovery; only 429 is a rate limit.
            raise ChallengeRequired(
                ema_cookies.opener_clearance_value(opener), status=e.code
            ) from e
        if e.code in LIMIT_STATUSES:
            retry_after = e.headers.get("Retry-After") if e.headers else None
            raise RateLimited(e.code, retry_after) from e
        raise
    except BaseException:
        # Network error, timeout, or Ctrl-C mid-write: never leave a partial file.
        tmp.unlink(missing_ok=True)
        raise


def probe_status(url: str, opener: urllib.request.OpenerDirector,
                 timeout: float = 30) -> int | None:
    """GET a URL through the opener and return ONLY its HTTP status — no file write.

    Used to confirm an antibot gate before prompting the user: a real gate is
    IP/cookie-scoped, so it rejects EVERY doc. If a DIFFERENT doc still returns 200
    with the same cookie, the failing doc's 403 wasn't a gate (doc-specific/transient)
    and the run shouldn't stall on the interactive prompt. Read-only by design (body
    discarded, nothing written) so it stays outside download_one's write contract and
    needs no index bookkeeping. Returns the status code, or None on a network error
    (caller treats None as inconclusive → prompt, the safe default).
    """
    req = urllib.request.Request(url, headers=BROWSER_HEADERS)
    try:
        with opener.open(req, timeout=timeout) as resp:
            resp.read(1)  # touch the stream; body otherwise discarded
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code
    except Exception:  # noqa: BLE001 — network error → inconclusive
        return None


def confirm_gate(
    rows: list[dict],
    index: int,
    end_index: int,
    opener: urllib.request.OpenerDirector,
    n_probes: int = 3,
) -> ema_cookies.GateVerdict:
    """Determine whether a challenge is cookie-scoped or document-specific.

    Probe several other pending document URLs through the same opener. Any 200
    proves that the active cookie still works; 401/403 responses across the sample
    corroborate a real gate. With no other row available, preserve the established
    policy of treating the single failure as document-specific.
    """
    candidates = [
        url
        for row in rows[index + 1:end_index]
        for url in (row.get("document_url"),)
        if url and url.startswith("http")
    ]
    if not candidates:
        return ema_cookies.GateVerdict.NO_PROBE

    probe_urls = random.sample(candidates, min(n_probes, len(candidates)))
    saw_gate_status = False
    for probe_url in probe_urls:
        status = probe_status(probe_url, opener)
        if status == 200:
            return ema_cookies.GateVerdict.NOT_GATE
        if status in (401, 403):
            saw_gate_status = True
    return (
        ema_cookies.GateVerdict.GATE
        if saw_gate_status
        else ema_cookies.GateVerdict.INCONCLUSIVE
    )


def iter_pending(catalog_path: Path = CATALOG_PATH):
    """Yield catalog rows whose raw file is not yet on disk (directory diff).

    Scans 01_raw_files/ once up front (done_stems) so the diff is O(n+m), not a glob
    per row.
    """
    done = done_stems() if OUTPUT_DIR.is_dir() else set()
    with open(catalog_path, encoding="utf-8") as f:
        for line in f:
            row = json.loads(line)
            if row["row_hash"] not in done:
                yield row


def _sleep_cooldown(retry_after: str | None, bar: tqdm,
                    status: int | None = None) -> None:
    """Sleep after a rate-limit trip. Retry-After from EMA/CloudFront is known to
    be unreliable (observed `Retry-After: 0.000`), so we ignore it unless it's a
    sane positive number and instead use the provisional fixed cooldown.

    `status` (the 403/429 that tripped us) is printed so the log distinguishes a
    genuine rate-limit code from anything else — the message used to read a flat
    "rate limited" with no code, which hid what EMA actually returned.
    """
    secs = TRIP_COOLDOWN_SECONDS
    try:
        if retry_after is not None:
            ra = float(retry_after)
            if ra > secs:  # only honor it if it asks for LONGER than our floor
                secs = ra
    except ValueError:
        pass
    code = f" (HTTP {status})" if status is not None else ""
    tqdm.write(f"  rate limited{code} — cooling down {secs:.0f}s before resuming")
    time.sleep(secs)


def download_pending(limit: int = 0, dry_run: bool = False,
                     pace: float = PACE_SECONDS) -> None:
    """Full-corpus loop: download every pending row at a steady glide, resumable.

    Pacing is the steady-glide policy at the top of this module (see the PACING
    note): a fixed `pace`-second delay between successful requests, no opening
    burst, leaving the token bucket full as a shock absorber. On a 429 it pauses
    for a fixed cooldown and retries the SAME row; after MAX_TRIP_COOLDOWNS trips
    in a row it stops (the IP is likely flagged). Per-doc failures are logged,
    never fatal.
    """
    pending = list(iter_pending())
    if limit > 0:
        pending = pending[:limit]

    if dry_run:
        n_done = len(done_stems()) if OUTPUT_DIR.is_dir() else 0
        print(f"{len(pending):,} documents pending download "
              f"(01_raw_files/ already has {n_done:,} entries).")
        return
    if not pending:
        print("Nothing to download — every catalog row has a raw file.")
        return

    LOG_DIR.mkdir(exist_ok=True)
    OUTPUT_DIR.mkdir(exist_ok=True)
    clearance = ema_cookies.ClearanceSession.from_browser()
    clearance.announce(write=tqdm.write)
    opener = make_opener(clearance.cookie_jar)

    n_ok = n_404 = n_nourl = n_failed = 0
    consecutive_cooldowns = 0
    failures: list[dict] = []
    stopped_early = False

    print(f"{len(pending):,} documents to download "
          f"(steady glide {pace}s; cooldown {TRIP_COOLDOWN_SECONDS}s on 429)")
    bar = tqdm(total=len(pending), unit="doc", desc="Downloading")
    try:
        i = 0
        while i < len(pending):
            row = pending[i]
            try:
                status, size = download_one(row, opener)
                if status == "ok":
                    n_ok += 1
                elif status == "404":
                    n_404 += 1
                elif status == "no_url":
                    n_nourl += 1
                consecutive_cooldowns = 0
                i += 1
                bar.update(1)
                bar.set_postfix(ok=n_ok, _404=n_404, failed=n_failed)
                time.sleep(pace)
            except RateLimited as rl:
                consecutive_cooldowns += 1
                if consecutive_cooldowns > MAX_TRIP_COOLDOWNS:
                    tqdm.write(f"  {consecutive_cooldowns} consecutive rate-limit "
                               "trips — stopping. Resume later; the IP may be flagged.")
                    break
                _sleep_cooldown(rl.retry_after, bar, status=rl.status)
                # Do NOT advance i — retry the same row after cooldown.
            except ChallengeRequired as challenge:
                result = clearance.recover(
                    challenge,
                    challenge_url=row.get("document_url"),
                    confirm_gate=lambda: confirm_gate(
                        pending, i, len(pending), opener
                    ),
                    write=tqdm.write,
                    clear_progress=bar.clear,
                )
                if result.action is ema_cookies.ChallengeAction.RETRY:
                    # The jar was reseeded in place; retry this exact row.
                    continue
                if result.action is ema_cookies.ChallengeAction.SKIP:
                    n_failed += 1
                    failures.append({
                        "row_hash": row["row_hash"],
                        "url": row.get("document_url"),
                        "error": result.reason or str(challenge),
                    })
                    consecutive_cooldowns = 0
                    i += 1
                    bar.update(1)
                    bar.set_postfix(ok=n_ok, _404=n_404, failed=n_failed)
                    time.sleep(pace)
                    continue

                tqdm.write(
                    "Quit at the challenge prompt — stopping. Rerun later to "
                    "resume from the same pending row."
                )
                stopped_early = True
                break
            except Exception as e:  # noqa: BLE001 — one bad doc shouldn't halt
                n_failed += 1
                failures.append({"row_hash": row["row_hash"],
                                 "url": row.get("document_url"), "error": str(e)})
                tqdm.write(f"  FAIL {row['row_hash']}: {e}")
                consecutive_cooldowns = 0
                i += 1
                bar.update(1)
                time.sleep(pace)
    except KeyboardInterrupt:
        bar.close()
        print(f"\nInterrupted. {n_ok:,} downloaded this run; rerun to resume.")
        _write_failures(failures)
        return
    bar.close()

    _write_failures(failures)
    if stopped_early:
        print(f"\nStopped early: {n_ok:,} downloaded this run; rerun to resume.")
        return
    print(f"\nDone: {n_ok:,} downloaded, {n_404:,} 404, {n_nourl:,} no-url, "
          f"{n_failed:,} failed.")


def _write_failures(failures: list[dict]) -> None:
    if not failures:
        return
    LOG_DIR.mkdir(exist_ok=True)
    path = LOG_DIR / "download_failed.json"
    with open(path, "w", encoding="utf-8") as f:
        json.dump(failures, f, indent=2)
    print(f"  {len(failures):,} failures logged to {path}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Download raw EMA documents by row_hash")
    parser.add_argument("--limit", type=int, default=0,
                        help="Download at most N pending docs (0 = all)")
    parser.add_argument("--dry-run", action="store_true",
                        help="Report pending count and exit")
    parser.add_argument("--pace", type=float, default=PACE_SECONDS,
                        help=f"Seconds between successful downloads (default {PACE_SECONDS})")
    args = parser.parse_args()

    if not CATALOG_PATH.exists():
        print(f"ERROR: {CATALOG_PATH} not found. Run s0_build_catalog.py first.")
        sys.exit(1)
    OUTPUT_DIR.mkdir(exist_ok=True)
    download_pending(limit=args.limit, dry_run=args.dry_run, pace=args.pace)


if __name__ == "__main__":
    main()

