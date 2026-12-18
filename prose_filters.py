"""
Prose pipeline filters for Docling-converted EMA markdown — record emitter.

Parses markdown into typed blocks, groups them into sections, judges each
section and block (keep/drop + reason), linearizes surviving table cells, and
emits one nested decision record per doc. Clean markdown is a *projection* of
that record (every block marked keep, regardless of its parent section decision),
produced by record_to_clean_markdown.

The linguistic filter (verb-ratio, symbol-ratio, table linearization, langdetect)
is kept verbatim from the tuned old-world pipeline; only the assembly step
changed — from concatenating a string to building decision-bearing records.

Usage (batch — fast, batches spaCy calls across all docs):
    from prose_filters import build_records_batch
    records, failed = build_records_batch({rh: text, ...}, {rh: type, ...})

Usage (single doc — all-in-one updater):
    from prose_filters import build_record, record_to_clean_markdown
    record = build_record(row_hash, raw_markdown, doc_type)
    clean_md = record_to_clean_markdown(record)
"""

import os as _os
import re
from dataclasses import dataclass

import spacy
from langdetect import detect, LangDetectException, DetectorFactory

# ── Module-level setup ──────────────────────────────────────────────────────

_nlp = spacy.load("en_core_web_sm", disable=["ner", "lemmatizer", "parser"])
DetectorFactory.seed = 0
_N_PROCESS = _os.cpu_count() or 1
# Only spin up the multiprocess pool for genuinely large batches. spaCy's
# n_process>1 forks a fresh worker pool PER .pipe() call, and on macOS (spawn
# start method) each worker re-imports this module and re-materializes the spaCy
# model — measured at ~12s to segment a handful of short texts vs ~20ms with
# n_process=1. The full-corpus batch build pipes thousands of texts at once and
# genuinely benefits; the all-in-one updater pipes ONE doc's few sections at a
# time and would pay that spawn cost twice per doc for nothing. Below this many
# texts, stay single-process. Output is identical either way (segmentation is
# deterministic regardless of process count) — this is purely a speed guard.
_N_PROCESS_MIN_BATCH = 500


# ── Constants ────────────────────────────────────────────────────────────────

DISCARD_KINDS = {"image", "code_fence", "formula"}

RE_HEADING = re.compile(r"^#{1,6}\s")

SYMBOL_RATIO_THRESHOLD = 0.51

RE_FOOTNOTE_URL = re.compile(
    r"^\d*\s*https?://\S+$"
    r"|^\d+\s+http"
)

MIN_SECTION_WORDS = 15
MIN_SUBSTANTIAL_BLOCK_WORDS = 6
MAX_METADATA_WORDS = 80
MIN_METADATA_RATIO = 0.30
MIN_FRAGMENTED_PARAS = 6
MAX_FRAGMENTED_WORDS = 3

RE_TABLE_SEP = re.compile(r"^\|[-:|\s]+\|$")

_META_CHARS = set("/()[]")

MIN_VERB_RATIO = 0.02

MIN_TABLE_VERB_RATIO = 0.02
MIN_NON_ENGLISH_RATIO = 0.50

MIN_CELL_WORDS = 8
CELL_DIGIT_SYMBOL_RATIO = 0.5
_CELL_META_CHARS = set("/()[]+-")

# Whole-table early-out: tied to the per-cell floor, never an independent gate.
# A table needs >= 1 cell of >= MIN_CELL_WORDS to survive (step 4b "no prose
# cell"), and a table with < MIN_CELL_WORDS total words cannot contain such a
# cell — so rejecting it here is provably lossless, just skips the per-cell work.
MIN_TABLE_WORDS = MIN_CELL_WORDS

MIN_CELL_VERB_RATIO = 0.05

# Reason emitted for every block in a section that was dropped wholesale.
SECTION_DISCARDED = "section_discarded"


# ── PUA (Symbol/Wingdings) normalization ──────────────────────────────────────
# Docling carried Symbol/Wingdings font bytes through as Private-Use-Area
# codepoints (PUA = 0xF000 + original font byte) instead of mapping them to real
# Unicode. ~13% of docs are affected. Two classes:
#   - mid-text, where the glyph IS content: "A<β>" = Aβ, "8.52 <µ>M", "<≥> 250
#     mg/kg", "(1 <→> 2)". Deleting these corrupts chemistry/dosing — they must
#     be MAPPED via the Adobe Symbol-font encoding (byte -> real Unicode).
#   - decorative (bullets, ticks, the Symbol space 0xF020) — deleted/spaced.
# Mapping here, at parse time, fixes BOTH projections (sections JSON + clean
# markdown) from one source. row_hash is unaffected (computed on the catalog row,
# not section content).

# Adobe Symbol font: font byte -> Unicode codepoint. GENERATED from the
# authoritative Unicode Consortium mapping
# (unicode.org/Public/MAPPINGS/VENDORS/ADOBE/symbol.txt, 2011-07-12), filtered to
# drop entries whose target is itself PUA (Symbol's own decorative bracket /
# trademark glyphs Unicode never assigned — those fall through to deletion).
# Stored as integer codepoints (chr() at runtime) to keep this source pure-ASCII.
# 160 entries.
_SYMBOL_BYTE_CP = {
    0x20: 0x0020, 0x21: 0x0021, 0x22: 0x2200, 0x23: 0x0023, 0x24: 0x2203, 0x25: 0x0025,
    0x26: 0x0026, 0x27: 0x220B, 0x28: 0x0028, 0x29: 0x0029, 0x2A: 0x2217, 0x2B: 0x002B,
    0x2C: 0x002C, 0x2D: 0x2212, 0x2E: 0x002E, 0x2F: 0x002F, 0x30: 0x0030, 0x31: 0x0031,
    0x32: 0x0032, 0x33: 0x0033, 0x34: 0x0034, 0x35: 0x0035, 0x36: 0x0036, 0x37: 0x0037,
    0x38: 0x0038, 0x39: 0x0039, 0x3A: 0x003A, 0x3B: 0x003B, 0x3C: 0x003C, 0x3D: 0x003D,
    0x3E: 0x003E, 0x3F: 0x003F, 0x40: 0x2245, 0x41: 0x0391, 0x42: 0x0392, 0x43: 0x03A7,
    0x44: 0x0394, 0x45: 0x0395, 0x46: 0x03A6, 0x47: 0x0393, 0x48: 0x0397, 0x49: 0x0399,
    0x4A: 0x03D1, 0x4B: 0x039A, 0x4C: 0x039B, 0x4D: 0x039C, 0x4E: 0x039D, 0x4F: 0x039F,
    0x50: 0x03A0, 0x51: 0x0398, 0x52: 0x03A1, 0x53: 0x03A3, 0x54: 0x03A4, 0x55: 0x03A5,
    0x56: 0x03C2, 0x57: 0x03A9, 0x58: 0x039E, 0x59: 0x03A8, 0x5A: 0x0396, 0x5B: 0x005B,
    0x5C: 0x2234, 0x5D: 0x005D, 0x5E: 0x22A5, 0x5F: 0x005F, 0x61: 0x03B1, 0x62: 0x03B2,
    0x63: 0x03C7, 0x64: 0x03B4, 0x65: 0x03B5, 0x66: 0x03C6, 0x67: 0x03B3, 0x68: 0x03B7,
    0x69: 0x03B9, 0x6A: 0x03D5, 0x6B: 0x03BA, 0x6C: 0x03BB, 0x6D: 0x00B5, 0x6E: 0x03BD,
    0x6F: 0x03BF, 0x70: 0x03C0, 0x71: 0x03B8, 0x72: 0x03C1, 0x73: 0x03C3, 0x74: 0x03C4,
    0x75: 0x03C5, 0x76: 0x03D6, 0x77: 0x03C9, 0x78: 0x03BE, 0x79: 0x03C8, 0x7A: 0x03B6,
    0x7B: 0x007B, 0x7C: 0x007C, 0x7D: 0x007D, 0x7E: 0x223C, 0xA0: 0x20AC, 0xA1: 0x03D2,
    0xA2: 0x2032, 0xA3: 0x2264, 0xA4: 0x2044, 0xA5: 0x221E, 0xA6: 0x0192, 0xA7: 0x2663,
    0xA8: 0x2666, 0xA9: 0x2665, 0xAA: 0x2660, 0xAB: 0x2194, 0xAC: 0x2190, 0xAD: 0x2191,
    0xAE: 0x2192, 0xAF: 0x2193, 0xB0: 0x00B0, 0xB1: 0x00B1, 0xB2: 0x2033, 0xB3: 0x2265,
    0xB4: 0x00D7, 0xB5: 0x221D, 0xB6: 0x2202, 0xB7: 0x2022, 0xB8: 0x00F7, 0xB9: 0x2260,
    0xBA: 0x2261, 0xBB: 0x2248, 0xBC: 0x2026, 0xBF: 0x21B5, 0xC0: 0x2135, 0xC1: 0x2111,
    0xC2: 0x211C, 0xC3: 0x2118, 0xC4: 0x2297, 0xC5: 0x2295, 0xC6: 0x2205, 0xC7: 0x2229,
    0xC8: 0x222A, 0xC9: 0x2283, 0xCA: 0x2287, 0xCB: 0x2284, 0xCC: 0x2282, 0xCD: 0x2286,
    0xCE: 0x2208, 0xCF: 0x2209, 0xD0: 0x2220, 0xD1: 0x2207, 0xD5: 0x220F, 0xD6: 0x221A,
    0xD7: 0x22C5, 0xD8: 0x00AC, 0xD9: 0x2227, 0xDA: 0x2228, 0xDB: 0x21D4, 0xDC: 0x21D0,
    0xDD: 0x21D1, 0xDE: 0x21D2, 0xDF: 0x21D3, 0xE0: 0x25CA, 0xE1: 0x2329, 0xE5: 0x2211,
    0xF1: 0x232A, 0xF2: 0x222B, 0xF3: 0x2320, 0xF5: 0x2321,
}
# PUA codepoint (0xF000 + byte) -> replacement char. Any PUA char NOT in this map
# is a decorative dingbat (Wingdings bullets/ticks, Symbol bracket-extenders) and
# is deleted. Leading bullet-marker PUA is handled downstream (sentence builder's
# list-lead strip); here we map content glyphs (Greek/math/arrows) in place.
_PUA_MAP = {0xF000 + b: chr(u) for b, u in _SYMBOL_BYTE_CP.items()}
_PUA_RE = re.compile("[\ue000-\uf8ff]")


def normalize_pua(text: str) -> str:
    """Map Symbol-font PUA codepoints to real Unicode; drop decorative ones.

    Mapped chars (Greek, math, arrows) become their true Unicode; unmapped PUA
    (bullets, ticks, other dingbats) are deleted. Idempotent and safe on text
    with no PUA (returns it unchanged).
    """
    if not _PUA_RE.search(text):
        return text
    return _PUA_RE.sub(lambda mm: _PUA_MAP.get(ord(mm.group()), ""), text)


# ── Block dataclass ──────────────────────────────────────────────────────────

@dataclass
class Block:
    kind: str       # heading, paragraph, table, list, image, code_fence, formula
    content: str    # raw markdown (preserved exactly)
    level: int = 0  # heading level (1-6), 0 for non-headings


# ── Parsing ──────────────────────────────────────────────────────────────────

def parse_blocks(text: str) -> list[Block]:
    """Parse Docling markdown into typed blocks."""
    text = normalize_pua(text)   # map Symbol-font PUA glyphs before any parsing
    lines = text.split("\n")
    blocks = []
    i = 0

    while i < len(lines):
        line = lines[i]
        stripped = line.strip()

        if not stripped:
            i += 1
            continue

        if stripped.startswith("```"):
            fence_lines = [line]
            i += 1
            while i < len(lines):
                fence_lines.append(lines[i])
                if lines[i].strip().startswith("```"):
                    i += 1
                    break
                i += 1
            blocks.append(Block("code_fence", "\n".join(fence_lines)))
            continue

        if stripped == "<!-- image -->":
            blocks.append(Block("image", stripped))
            i += 1
            continue

        if "formula-not-decoded" in stripped:
            blocks.append(Block("formula", stripped))
            i += 1
            continue

        m = re.match(r"^(#{1,6})\s+(.*)", line)
        if m:
            blocks.append(Block("heading", line.rstrip(), level=len(m.group(1))))
            i += 1
            continue

        if stripped.startswith("|"):
            table_lines = []
            while i < len(lines) and lines[i].strip().startswith("|"):
                table_lines.append(lines[i].rstrip())
                i += 1
            blocks.append(Block("table", "\n".join(table_lines)))
            continue

        if re.match(r"^-\s", stripped) or re.match(r"^\d+\.\s", stripped):
            list_lines = []
            while i < len(lines):
                s = lines[i].strip()
                if not s:
                    break
                if re.match(r"^-\s", s) or re.match(r"^\d+\.\s", s):
                    list_lines.append(lines[i].rstrip())
                    i += 1
                else:
                    break
            blocks.append(Block("list", "\n".join(list_lines)))
            continue

        para_lines = []
        while i < len(lines):
            s = lines[i].strip()
            if not s:
                break
            if (RE_HEADING.match(s) or s.startswith("|") or s == "<!-- image -->"
                    or s.startswith("```") or "formula-not-decoded" in s
                    or re.match(r"^-\s", s) or re.match(r"^\d+\.\s", s)):
                break
            para_lines.append(lines[i].rstrip())
            i += 1
        if para_lines:
            blocks.append(Block("paragraph", "\n".join(para_lines)))

    return blocks


# ── Block filter ─────────────────────────────────────────────────────────────

def symbol_ratio(text: str) -> float:
    """Fraction of non-space characters that are non-alphanumeric."""
    non_space = text.replace(" ", "")
    if not non_space:
        return 0.0
    alnum = sum(c.isalnum() for c in non_space)
    return 1.0 - (alnum / len(non_space))


def _line_junk_reason(text: str) -> str | None:
    if not text:
        return "empty"
    if re.match(r"^\d[\d\s]*$", text):
        return "standalone_number"
    if len(text) == 1 and not text.isalnum():
        return "single_symbol"
    if re.search(r"\.{4,}", text):
        return "toc_entry"
    if RE_FOOTNOTE_URL.match(text):
        return "url_line"
    if symbol_ratio(text) > SYMBOL_RATIO_THRESHOLD:
        return "high_symbol_ratio"
    return None


def is_junk_block(block: Block) -> str | None:
    """Return discard reason if block is junk, None if it should stay."""
    if block.kind in ("heading", "table") or block.kind in DISCARD_KINDS:
        return None

    lines = block.content.split("\n")
    junk_lines = []
    for line in lines:
        text = line.strip()
        text_clean = re.sub(r"^-\s+", "", text)
        text_clean = re.sub(r"^\d+\.\s+", "", text_clean)
        reason = _line_junk_reason(text_clean)
        if reason:
            junk_lines.append(reason)

    if len(junk_lines) == len(lines):
        return junk_lines[0]
    return None


# ── Section helpers ──────────────────────────────────────────────────────────

def split_into_sections(blocks: list[Block]) -> list[list[Block]]:
    sections = []
    current = []
    for b in blocks:
        if b.kind == "heading":
            if current:
                sections.append(current)
            current = [b]
        else:
            current.append(b)
    if current:
        sections.append(current)
    return sections


def block_word_count(block: Block) -> int:
    if block.kind == "table":
        return len(table_clean_text(block).split())
    return len(block.content.split())


def section_text(section: list[Block]) -> str:
    # Tables are excluded: the section verdict is computed on non-table content
    # only, so a table cannot rescue its section from being judged thin/metadata.
    parts = []
    for b in section:
        if b.kind in ("heading", "table") or b.kind in DISCARD_KINDS:
            continue
        if is_junk_block(b):
            continue
        parts.append(b.content)
    return " ".join(parts)


def section_word_count(section: list[Block]) -> int:
    return len(section_text(section).split())


def section_has_substantial_block(section: list[Block]) -> bool:
    for b in section:
        if b.kind in ("heading", "table") or b.kind in DISCARD_KINDS:
            continue
        if is_junk_block(b):
            continue
        if block_word_count(b) >= MIN_SUBSTANTIAL_BLOCK_WORDS:
            return True
    return False


def meta_token_ratio(text: str) -> float:
    tokens = text.split()
    if not tokens:
        return 0.0
    return sum(
        1 for t in tokens
        if any(c.isdigit() for c in t) or any(c in _META_CHARS for c in t)
    ) / len(tokens)


def is_fragmented_section(section: list[Block]) -> str | None:
    paras = [b for b in section
             if b.kind == "paragraph" and not is_junk_block(b)]
    if len(paras) < MIN_FRAGMENTED_PARAS:
        return None
    short = sum(1 for b in paras if len(b.content.split()) <= MAX_FRAGMENTED_WORDS)
    ratio = short / len(paras)
    if ratio >= 0.5:
        return f"fragmented: {len(paras)} paras, {short} short ({ratio:.0%})"
    return None


def is_thin_section(section: list[Block]) -> str | None:
    wc = section_word_count(section)
    if wc < MIN_SECTION_WORDS:
        return f"thin: {wc} words"
    if not section_has_substantial_block(section):
        return f"no block >= {MIN_SUBSTANTIAL_BLOCK_WORDS}w"
    if wc <= MAX_METADATA_WORDS:
        txt = section_text(section)
        mr = meta_token_ratio(txt)
        if mr >= MIN_METADATA_RATIO:
            return f"metadata: {wc}w, {mr:.0%} meta-tokens"
    frag = is_fragmented_section(section)
    if frag:
        return frag
    return None


# ── Table helpers ────────────────────────────────────────────────────────────

def table_cell_texts(block: Block) -> list[str]:
    cells = []
    for line in block.content.split("\n"):
        if RE_TABLE_SEP.match(line.strip()):
            continue
        parts = [c.strip() for c in line.split("|") if c.strip()]
        cells.extend(parts)
    return cells


def table_clean_text(block: Block) -> str:
    return " ".join(table_cell_texts(block))


def _detect_lang(text: str) -> str | None:
    try:
        return detect(text)
    except LangDetectException:
        return None


def is_junk_table_heuristic_no_spacy(block: Block) -> str | None:
    """Table heuristic checks that do NOT require spaCy (tiny only)."""
    words = table_clean_text(block).split()
    if len(words) < MIN_TABLE_WORDS:
        return f"tiny table: {len(words)}w"
    return None


def parse_table_rows(block: Block) -> tuple[list[str], list[list[str]]]:
    headers = []
    data_rows = []
    header_done = False
    for line in block.content.split("\n"):
        stripped = line.strip()
        if RE_TABLE_SEP.match(stripped):
            continue
        cells = [c.strip() for c in stripped.strip("|").split("|")]
        if not header_done:
            headers = cells
            header_done = True
        else:
            data_rows.append(cells)
    return headers, data_rows


# ── Cell helpers ─────────────────────────────────────────────────────────────

def cell_digit_symbol_ratio(text: str) -> float:
    non_space = text.replace(" ", "")
    if not non_space:
        return 0.0
    return sum(1 for c in non_space if c.isdigit() or c in _CELL_META_CHARS) / len(non_space)


def is_junk_cell_heuristic(text: str) -> str | None:
    text = text.strip()
    if not text:
        return "empty"
    words = text.split()
    if len(words) < MIN_CELL_WORDS:
        return f"tiny: {len(words)}w"
    if re.search(r"\.{4,}", text):
        return "dot leaders"
    dsr = cell_digit_symbol_ratio(text)
    if dsr >= CELL_DIGIT_SYMBOL_RATIO:
        return f"digit/symbol: {dsr:.0%}"
    return None


def _normalize_for_dedup(text: str) -> str:
    return re.sub(r"\s+", " ", text.strip().lower())


# ── spaCy helpers ────────────────────────────────────────────────────────────

def _verb_ratio(doc) -> float:
    n = len(doc)
    if n == 0:
        return 0.0
    return sum(1 for t in doc if t.pos_ in ("VERB", "AUX")) / n


def _batch_spacy(texts: list[str], batch_size: int = 256) -> tuple[list, set[int]]:
    """Run _nlp.pipe on a list of texts, return (docs, skipped_indices).

    Texts exceeding spaCy's max_length are skipped to avoid crashing
    subprocesses when n_process > 1. Skipped positions get None.
    """
    if len(texts) == 0:
        return [], set()

    max_len = _nlp.max_length
    skipped = {i for i, t in enumerate(texts) if len(t) > max_len}

    if skipped:
        safe_texts = [t for i, t in enumerate(texts) if i not in skipped]
    else:
        safe_texts = texts

    n_proc = _N_PROCESS if len(safe_texts) >= _N_PROCESS_MIN_BATCH else 1
    safe_docs = list(_nlp.pipe(safe_texts, batch_size=batch_size, n_process=n_proc))

    if not skipped:
        return safe_docs, set()

    docs = []
    safe_iter = iter(safe_docs)
    for i in range(len(texts)):
        if i in skipped:
            docs.append(None)
        else:
            docs.append(next(safe_iter))
    return docs, skipped


# ── Record-emitting batch pipeline ───────────────────────────────────────────
#
# Same staged pipeline as the old-world string pipeline:
#   1. Parse all docs and split them into sections
#   2. Apply the heuristic section filter (thin/fragmented/metadata)
#   3. Batch spaCy: section verb ratio
#   4. Judge every table independently: tiny → cell heuristics → translation
#      → cell verb ratio → whole-table verb ratio
#   5. Assemble nested section and block decision records
#
# Tables are evaluated regardless of their section verdict, so a prose-bearing
# table can be kept inside a dropped section. Paragraphs and lists in dropped
# sections are emitted with reason=SECTION_DISCARDED; headings are decided
# afterward based on whether their section contains any kept content.

def _heading_text(block: Block) -> str:
    return re.sub(r"^#{1,6}\s+", "", block.content).strip()


def build_records_batch(
    texts: dict[str, str], types: dict[str, str]
) -> tuple[dict[str, dict], set[str]]:
    """Process multiple docs with batched spaCy, emitting decision records.

    Returns (records, failed) where records is {row_hash: record} and failed is
    a set of row_hashes skipped due to exceeding spaCy's max_length.
    """

    # ── 1. Parse all docs ──
    all_sections = {}  # doc_id -> list[list[Block]]
    failed_ids = set()
    for doc_id, raw in texts.items():
        all_sections[doc_id] = split_into_sections(parse_blocks(raw))

    # ── 2. Heuristic section filter (no spaCy) ──
    section_reason = {}  # (doc_id, sec_idx) -> reason or None
    for doc_id, sections in all_sections.items():
        for sec_idx, section in enumerate(sections):
            section_reason[(doc_id, sec_idx)] = is_thin_section(section)

    # ── 3. Batch spaCy: section verb ratios (only sections that passed heuristic) ──
    sec_keys = []
    sec_texts = []
    for doc_id, sections in all_sections.items():
        for sec_idx, section in enumerate(sections):
            if section_reason[(doc_id, sec_idx)]:
                continue
            txt = section_text(section)
            if txt.strip():
                sec_keys.append((doc_id, sec_idx))
                sec_texts.append(txt)

    sec_docs, sec_skipped = _batch_spacy(sec_texts)
    for i in sec_skipped:
        failed_ids.add(sec_keys[i][0])
    for (doc_id, sec_idx), spacy_doc in zip(sec_keys, sec_docs):
        if spacy_doc is None:
            continue
        vr = _verb_ratio(spacy_doc)
        if vr < MIN_VERB_RATIO:
            section_reason[(doc_id, sec_idx)] = f"verbless: {vr:.0%} verb tokens"

    # ── 4. Tables — judged independently of section (tiny → prose → verb → translation) ──
    table_status = {}  # (doc_id, sec_idx, blk_pos) -> "rejected" | "needs_spacy" | "kept"
    table_reason = {}  # key -> rejection reason
    table_blocks = {}  # key -> Block
    # Tables are judged independently of their section verdict (matches the
    # experimental notebook): a prose-bearing table is kept even if its section
    # is dropped, so every table is evaluated regardless of the section verdict.
    for doc_id, sections in all_sections.items():
        for sec_idx, section in enumerate(sections):
            for blk_pos, b in enumerate(section):
                if b.kind != "table":
                    continue
                key = (doc_id, sec_idx, blk_pos)
                reason = is_junk_table_heuristic_no_spacy(b)
                if reason:
                    table_status[key] = "rejected"
                    table_reason[key] = reason
                else:
                    table_status[key] = "needs_spacy"
                    table_blocks[key] = b

    # ── 4b. Per-cell junk detect (cheap) → surviving cells per table ──
    # Cheapest-first: junk cells (empty / <6 words / dot-leaders / digit-symbol)
    # never reach langdetect or spaCy. surviving_cells[tkey] = [(col, row, text)].
    # A table with no surviving cell is rejected here, before any heavy check.
    surviving_cells = {}
    for tkey, block in table_blocks.items():
        _, data_rows = parse_table_rows(block)
        survivors = []
        for row_idx, row in enumerate(data_rows):
            for col_idx, cell in enumerate(row):
                if not cell.strip():
                    continue
                if is_junk_cell_heuristic(cell):
                    continue
                survivors.append((col_idx, row_idx, cell))
        if survivors:
            surviving_cells[tkey] = survivors
        else:
            table_status[tkey] = "rejected"
            table_reason[tkey] = "no prose cell"

    # ── 4c. Translation check: langdetect over surviving cells only ──
    # Surviving cells already have >= MIN_CELL_WORDS words, so they clear the
    # langdetect word floor; no extra gate needed.
    for tkey, survivors in surviving_cells.items():
        if table_status.get(tkey) == "rejected":
            continue
        n_checked = n_non_en = 0
        for _, _, cell in survivors:
            lang = _detect_lang(cell)
            if lang is None:
                continue
            n_checked += 1
            if lang != "en":
                n_non_en += 1
        if n_checked >= 3 and n_non_en / n_checked >= MIN_NON_ENGLISH_RATIO:
            table_status[tkey] = "rejected"
            table_reason[tkey] = (
                f"translation table: {n_non_en / n_checked:.0%} non-English "
                f"({n_checked} cells checked)"
            )

    # ── 4d. Single spaCy pass over surviving cells of remaining tables ──
    # One verb-ratio per cell serves BOTH the table keep/drop decision (kept iff
    # >= 1 cell is linearizable prose) AND the linearization input below.
    cell_keys = []
    cell_texts = []
    for tkey, survivors in surviving_cells.items():
        if table_status.get(tkey) == "rejected":
            continue
        for col_idx, row_idx, cell in survivors:
            cell_keys.append((tkey, col_idx, row_idx))
            cell_texts.append(cell)

    cell_vr_docs, cell_vr_skipped = _batch_spacy(cell_texts)
    for i in cell_vr_skipped:
        failed_ids.add(cell_keys[i][0][0])
    cell_vr_map = {}
    for (tkey, col_idx, row_idx), spacy_doc in zip(cell_keys, cell_vr_docs):
        if spacy_doc is None:
            continue
        cell_vr_map[(tkey, col_idx, row_idx)] = _verb_ratio(spacy_doc)

    # Table provisionally survives iff >= 1 surviving cell is linearizable prose.
    for tkey, survivors in surviving_cells.items():
        if table_status.get(tkey) == "rejected":
            continue
        has_prose = any(
            cell_vr_map.get((tkey, col_idx, row_idx), 0.0) >= MIN_CELL_VERB_RATIO
            for col_idx, row_idx, _ in survivors
        )
        if has_prose:
            table_status[tkey] = "kept"
        else:
            table_status[tkey] = "rejected"
            table_reason[tkey] = "no prose cell"

    # ── 4e. Whole-table verb-ratio gate (one spaCy call per surviving table) ──
    # A table can have one prose-ish cell yet be a data grid overall; this gate
    # rejects tables whose ENTIRE text is < MIN_TABLE_VERB_RATIO verbs, filtering
    # out number/term tables that slip past the per-cell check. Cheap: one call
    # per table (not per cell), only on tables still kept.
    tbl_vr_keys = []
    tbl_vr_texts = []
    for tkey, block in table_blocks.items():
        if table_status.get(tkey) != "kept":
            continue
        tbl_vr_keys.append(tkey)
        tbl_vr_texts.append(table_clean_text(block))

    tbl_vr_docs, tbl_vr_skipped = _batch_spacy(tbl_vr_texts)
    for i in tbl_vr_skipped:
        failed_ids.add(tbl_vr_keys[i][0])
    for tkey, spacy_doc in zip(tbl_vr_keys, tbl_vr_docs):
        if spacy_doc is None:
            continue
        vr = _verb_ratio(spacy_doc)
        n = len(spacy_doc)
        nv = sum(1 for t in spacy_doc if t.pos_ in ("VERB", "AUX"))
        if n > 0 and (nv == 0 or vr < MIN_TABLE_VERB_RATIO):
            table_status[tkey] = "rejected"
            table_reason[tkey] = f"table verbless: {vr:.0%}"

    # ── 6. Assemble nested decision records (skip failed docs) ──
    records = {}
    for doc_id, sections in all_sections.items():
        if doc_id in failed_ids:
            continue
        records[doc_id] = _assemble_record(
            doc_id, types.get(doc_id), sections,
            section_reason,
            table_status, table_reason, table_blocks, cell_vr_map,
        )

    return records, failed_ids


def pin_tables_to_end(blocks: list[dict]) -> list[dict]:
    """Pin every table block to the end of its section, reversibly.

    Operates on finalized decision-dicts (the `out_blocks` list, after every
    block has its decision/reason attached). It is a pure reorder — it never
    changes which blocks are kept, dropped, or why:

    1. Stamps each block's original 0-based index within the section as
       `source_order`. Sorting by `source_order` restores the pre-pin order from
       the sections JSON alone, with no need to re-parse docling markdown.
    2. Stable-partitions: all non-table blocks first (original relative order),
       then all table blocks (original relative order). Multiple tables keep
       their relative order; a table never crosses a heading because sections are
       split on headings upstream, so this only reorders within one section.

    All blocks are reordered regardless of decision (the record stores dropped
    blocks too), keeping `source_order` a true index over the whole section.
    """
    for i, b in enumerate(blocks):
        b["source_order"] = i
    non_tables = [b for b in blocks if b["kind"] != "table"]
    tables = [b for b in blocks if b["kind"] == "table"]
    return non_tables + tables


def _assemble_record(
    doc_id, doc_type, sections,
    section_reason,
    table_status, table_reason, table_blocks, cell_vr_map,
) -> dict:
    """Build one nested decision record for a doc.

    Block decisions are self-contained (the projection emits every kept block,
    no section gate):
    - tables use their independent table_status (kept even if section dropped);
    - paragraphs/lists follow the section verdict (dropped section → drop, reason
      section_discarded; kept section → intrinsic is_junk_block check);
    - a heading is kept iff its section contributes ANY kept block (kept prose or
      kept table) — this rescues a heading that labels a kept table inside an
      otherwise-dropped section. A heading with no surviving content is dropped.
    """
    out_sections = []
    for sec_idx, section in enumerate(sections):
        key = (doc_id, sec_idx)
        removed = section_reason[key] is not None

        head_block = section[0] if section and section[0].kind == "heading" else None
        header = _heading_text(head_block) if head_block else None

        # Pass 1: decide every non-heading block (heading positions deferred).
        out_blocks = [None] * len(section)
        any_kept_content = False
        for blk_pos, b in enumerate(section):
            if b.kind == "heading":
                continue  # decided in pass 2

            if b.kind == "table":
                tkey = (doc_id, sec_idx, blk_pos)
                if table_status.get(tkey) == "kept":
                    lin = _linearize_table_with_results(table_blocks[tkey], tkey, cell_vr_map)
                    out_blocks[blk_pos] = {
                        "kind": "table", "content": b.content,
                        "decision": "keep", "reason": None, "linearized": lin,
                    }
                    any_kept_content = True
                else:
                    out_blocks[blk_pos] = {
                        "kind": "table", "content": b.content,
                        "decision": "drop",
                        "reason": table_reason.get(tkey, "table rejected"),
                    }
                continue

            if b.kind in DISCARD_KINDS:
                out_blocks[blk_pos] = {
                    "kind": b.kind, "content": b.content,
                    "decision": "drop", "reason": f"discard_kind: {b.kind}",
                }
                continue

            # paragraph / list: follow the section verdict
            if removed:
                out_blocks[blk_pos] = {
                    "kind": b.kind, "content": b.content,
                    "decision": "drop", "reason": SECTION_DISCARDED,
                }
            else:
                junk = is_junk_block(b)
                if junk:
                    out_blocks[blk_pos] = {
                        "kind": b.kind, "content": b.content,
                        "decision": "drop", "reason": junk,
                    }
                else:
                    out_blocks[blk_pos] = {
                        "kind": b.kind, "content": b.content,
                        "decision": "keep", "reason": None,
                    }
                    any_kept_content = True

        # Pass 2: heading rescue — keep iff the section kept any content.
        for blk_pos, b in enumerate(section):
            if b.kind != "heading":
                continue
            if any_kept_content:
                out_blocks[blk_pos] = {
                    "kind": "heading", "content": b.content,
                    "decision": "keep", "reason": None,
                }
            else:
                out_blocks[blk_pos] = {
                    "kind": "heading", "content": b.content,
                    "decision": "drop",
                    "reason": SECTION_DISCARDED if removed else "no kept content",
                }

        out_sections.append({
            "header": header,
            "order": sec_idx,
            "decision": "drop" if removed else "keep",
            "reason": section_reason[key],
            "blocks": pin_tables_to_end(out_blocks),
        })

    return {"row_hash": doc_id, "type": doc_type, "sections": out_sections}


def _linearize_table_with_results(block: Block, tkey: tuple, cell_vr_map: dict) -> list[dict]:
    """Linearize a kept table into a list of structured prose-cell items.

    One item per surviving cell, in row-major (reading) order. A cell survives
    the same two gates as before — is_junk_cell_heuristic + MIN_CELL_VERB_RATIO
    (verb ratios reused from the batch, no second spaCy pass).

    Each item is self-describing so the downstream sentence layer can use it
    standalone:
        {"row": int, "col": int, "header": str|None,
         "row_label": str|None, "text": str}
    - header    = the cell's column header (None if absent/blank).
    - row_label = first non-empty cell of the row (the stub/subject), None when
      that stub IS this cell (would just duplicate `text`).
    - row/col   = coordinates into parse_table_rows' data_rows (header excluded);
      derivable against the block's verbatim `content`.

    Dedup is text-only and whole-table: full normalized cell text, first
    occurrence in row-major order wins, identical text anywhere else dropped.
    On collision the loser's coordinates are discarded (lossy by design — repeated
    prose in a table is a docling artifact, and `content` retains everything).
    """
    headers, data_rows = parse_table_rows(block)
    if not headers or not data_rows:
        return []

    items = []
    seen = set()  # normalized text, whole-table

    for row_idx, row in enumerate(data_rows):
        # Stub/subject: first non-empty cell in the row (heuristic).
        row_label = None
        row_label_col = None
        for col_idx, cell in enumerate(row):
            if cell.strip():
                row_label = cell.strip()
                row_label_col = col_idx
                break

        for col_idx, cell in enumerate(row):
            if not cell.strip():
                continue
            if is_junk_cell_heuristic(cell):
                continue
            vr = cell_vr_map.get((tkey, col_idx, row_idx), 0.0)
            if vr < MIN_CELL_VERB_RATIO:
                continue

            norm = _normalize_for_dedup(cell)
            if norm in seen:
                continue
            seen.add(norm)

            header = headers[col_idx].strip() if col_idx < len(headers) else ""
            items.append({
                "row": row_idx,
                "col": col_idx,
                "header": header or None,
                "row_label": row_label if col_idx != row_label_col else None,
                "text": cell.strip(),
            })

    return items


# ── Projection: record → clean markdown ──────────────────────────────────────

def record_to_clean_markdown(record: dict) -> str:
    """Clean markdown = every kept block, verbatim, joined by blank lines.

    Block decisions are self-contained (tables judged independently, headings
    rescued when they label kept content), so the projection emits every block
    with decision == keep and does not re-gate on the section verdict. Tables
    contribute their verbatim `content` (the readable table); their `linearized`
    field is reserved for the downstream sentence layer. Single source of
    clean-md truth (driver + updater).
    """
    parts = []
    for section in record["sections"]:
        for block in section["blocks"]:
            if block["decision"] == "keep":
                parts.append(block["content"])
    return "\n\n".join(parts)


# ── Single-doc convenience wrapper (all-in-one updater) ──────────────────────

def build_record(row_hash: str, text: str, doc_type: str | None = None) -> dict:
    """Process a single doc. Convenience wrapper around build_records_batch."""
    records, failed = build_records_batch({row_hash: text}, {row_hash: doc_type})
    if row_hash in failed:
        raise ValueError("Text exceeds spaCy's max_length limit")
    return records[row_hash]
