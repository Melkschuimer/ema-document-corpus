"""Shared utilities for the EMA dataset pipeline.

Stdlib-only by design: the identity spine (row hashing, catalog iteration) must
be reproducible on any machine with no third-party deps to pin. Higher stages
(convert/embed) bring their own heavy deps; this module stays clean so the
all-in-one updater can import it freely.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Iterator

# --- Identity / hashing convention -----------------------------------------
#
# The unit of identity is a hash of the entire catalog row. We hash the row's
# content fields only -- the row WITHOUT its `row_hash` key -- so the hash is
# self-consistent: a reproducer drops `row_hash`, re-serializes the rest
# identically, and must get the same digest.
#
# `ensure_ascii=True` makes the hash input pure-ASCII bytes, immune to codec /
# BOM / locale corruption. We deliberately do NOT sort keys: key-order drift
# across EMA API versions is an accepted "deal-with-it-if-it-happens" failure
# mode, not something we canonicalize against.
#
# The stored `row_hash` is a TRUNCATED prefix of the SHA-256 hex digest
# (`HASH_LENGTH` chars), chosen for readability. 16 hex chars = 64 bits; at the
# ~68k-row corpus scale the birthday-collision probability is ~1e-10. The prefix
# length is part of the reproduction contract and is recorded in the catalog
# meta sidecar (`hash_length`), so a reproducer knows to truncate identically.

import hashlib

HASH_ALGORITHM = "sha256"
HASH_ENCODING = "hex"
HASH_LENGTH = 16  # chars of the hex digest kept (truncated prefix)
HASH_ENSURE_ASCII = True
HASH_SORT_KEYS = False
ROW_HASH_KEY = "row_hash"

# Default filenames / locations for the step-0 catalog artifact.
DEFAULT_INPUT_JSON = "documents_all_en_only_en.json"
DEFAULT_CATALOG_DIR = "00_catalog"
CATALOG_JSONL_NAME = "catalog.jsonl"
CATALOG_META_NAME = "catalog.meta.json"


# --- Release: document types whose original files are withheld ---------------
#
# The public release leaves these types out of Level 1 (original files) because
# they are likely to contain third-party content (company presentations, risk
# management plans, letters, and EMA's catch-all types). Their text levels are
# released; the original files can be fetched from EMA with
# `update_dataset.py --fetch-missing-raw`. Used by `withhold_raw_files.py`.
WITHHELD_RAW_TYPES = frozenset({
    "presentation",
    "rmp",
    "rmp-summary",
    "outside-EU-rmp-summary",
    "dhpc",
    "withdrawal-letter",
    "pip-discontinuation",
    "other",
    "unknown",
})


def row_hash(row: dict) -> str:
    """Compute the canonical row hash for a catalog row.

    The input must NOT contain a `row_hash` key -- callers strip it first when
    re-verifying a stored line. Serialization is pinned to the constants above
    so every machine produces identical bytes, and the digest is truncated to
    the first `HASH_LENGTH` hex chars (the stored identity).
    """
    payload = json.dumps(
        row,
        ensure_ascii=HASH_ENSURE_ASCII,
        sort_keys=HASH_SORT_KEYS,
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()[:HASH_LENGTH]


# --- Sentence hashes ---------------------------------------------------------
#
# Level 4 stores two content hashes per sentence candidate so that anything
# derived from a sentence (a score, a label) can be keyed on its content instead
# of its position. Both are SHA-256 over UTF-8 bytes of the text exactly as
# stored (no normalization), truncated to `HASH_LENGTH` hex chars like `row_hash`.
#
#   text_hash     sha256(text)
#   context_hash  sha256(prev_sent + SEP + text + SEP + next_sent), with a
#                 missing neighbour written as the empty string
#
# SEP is the ASCII unit separator, which must not occur in sentence text;
# `context_hash` refuses input that contains it, so the three fields can never
# run into each other. The same values in SQL (DuckDB):
#   substr(sha256(text), 1, 16)
#   substr(sha256(concat_ws(chr(31), coalesce(prev_sent, ''), text,
#                           coalesce(next_sent, ''))), 1, 16)

SENTENCE_HASH_SEPARATOR = "\x1f"


def text_hash(text: str) -> str:
    """Hash of one sentence's stored text."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:HASH_LENGTH]


def context_hash(prev_sent: str | None, text: str, next_sent: str | None) -> str:
    """Hash of a retained sentence together with its stored prev/next context."""
    parts = (prev_sent or "", text, next_sent or "")
    if any(SENTENCE_HASH_SEPARATOR in part for part in parts):
        raise ValueError("sentence text contains the hash separator (U+001F)")
    payload = SENTENCE_HASH_SEPARATOR.join(parts).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()[:HASH_LENGTH]


def file_sha256(path: str | Path) -> str:
    """Return the FULL SHA-256 hex digest of a file's raw bytes.

    Whole-file provenance hashing -- distinct from `row_hash`. This is NOT
    truncated to `HASH_LENGTH`: it is the complete 64-char digest, used to bind
    an artifact to the exact bytes it was built from (e.g. the source catalog
    JSON). `row_hash` is per-row *identity* (truncated prefix); this is per-file
    *integrity* (full digest). Streams through the file so large inputs don't
    have to be slurped into memory.
    """
    with open(path, "rb") as f:
        return hashlib.file_digest(f, HASH_ALGORITHM).hexdigest()


def iter_catalog_rows(path: str | Path) -> Iterator[dict]:
    """Yield each row from the EMA catalog JSON (`{meta, data: [...]}`).

    The source is a single JSON blob, so this loads it fully and then yields;
    the iterator shape is for ergonomic reuse by later stages, not streaming
    parse (68k small rows fit in memory trivially).
    """
    yield from _load_source_json(path)["data"]


def load_catalog_meta(path: str | Path) -> dict:
    """Return the source `meta` block (`{total_records, timestamp}`)."""
    return _load_source_json(path).get("meta", {})


# --- Malformed-source tolerance --------------------------------------------
#
# EMA's catalog export has (as of 2026-07) intermittently shipped INVALID JSON:
# adjacent records in the `data` array separated by whitespace with the comma
# MISSING (`}   {` instead of `},{`). It parses fine some days and not others, so
# we can't assume it's fixed. STRICT-PARSE-FIRST: try plain json.loads; only on a
# JSONDecodeError apply the minimal comma repair and re-parse. This makes the
# repair a complete NO-OP the moment EMA fixes their export — a valid file never
# hits the repair path — while letting every consumer ingest a malformed one.
#
# The repair inserts a comma ONLY at a `}<whitespace>{` boundary that sits OUTSIDE
# any string literal. It CANNOT be a plain regex sub: EMA titles contain literal
# `} {` inside string values (chemical names like `[3-({2-} {p-4)]`), and a global
# `\}(\s+)\{` sub would inject a comma inside those strings — mutating the record's
# bytes and so its `row_hash` (verified: it diverges). Instead we scan the text
# tracking whether we're inside a string (honoring backslash escapes) and only fix
# boundaries in structural position, so no byte inside a record is ever touched.


def repair_catalog_json(text: str) -> str:
    """Insert missing inter-record commas in a malformed EMA catalog body.

    Rewrites `}<ws>{` → `},<ws>{` ONLY when the `}` and `{` are structural (outside
    a string literal); a no-op on already-valid JSON, on boundaries that already
    have their comma, and on `} {` occurring inside a string value. Content inside
    records — and therefore every row_hash — is untouched.
    """
    out: list[str] = []
    in_string = False
    escaped = False
    n = len(text)
    for i, ch in enumerate(text):
        out.append(ch)
        if in_string:
            # Track string exit, honoring backslash escapes so an escaped quote
            # (`\"`) or escaped backslash (`\\`) doesn't falsely close the string.
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_string = False
            continue
        if ch == '"':
            in_string = True
        elif ch == "}":
            # Structural `}`. If only whitespace separates it from the next
            # structural `{`, the inter-record comma is missing → insert one.
            j = i + 1
            while j < n and text[j].isspace():
                j += 1
            if j < n and text[j] == "{":
                out.append(",")
    return "".join(out)


def _load_source_json(path: str | Path) -> dict:
    """Parse the EMA source JSON, tolerating the missing-comma malformation.

    Strict json.loads first (so a valid file is unchanged); on JSONDecodeError,
    apply repair_catalog_json and retry once. Any other error, or a second parse
    failure, propagates — we only paper over the known boundary-comma bug.
    """
    text = Path(path).read_text(encoding="utf-8")
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return json.loads(repair_catalog_json(text))
