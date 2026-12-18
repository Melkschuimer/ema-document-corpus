"""
Sentence-layer logic: segment judged section records into sentences.

Every parameter (the gate, list rule, rejoin, and leading-PUA strip) was settled
empirically during development. See script_workflows/s4_build_sentences.md for
the stage workflow.

Kept separate from prose_filters.py because the two stages need different spaCy
configs: the sections stage runs the tagger (verb ratio) with the parser off;
the sentence stage runs *senter* (tok2vec-only) with tagger AND parser off. One
shared nlp can't carry both, so each stage owns its load.

The walk is a pure function of the input strings: senter is deterministic, the
gate is pure string heuristics (no POS/model). Duplicate block-texts safely share
one segmentation — exploited by segment_texts_batch's dedup cache.

NOT handled here (deferred, see handoff): dedup of repeated boilerplate sentences
across docs (v1 ships duplicates); an abbreviation guard for senter's
`Fig. | 3` false-split (acceptable for v1); mid-text PUA -> Unicode mapping
(upstream task in prose_filters.py, re-runs 03_sections/).
"""

import os
import re
from itertools import pairwise

import spacy

# ── Regexes / constants (verbatim from notebook cell 8) ──────────────────────

WORD_RE = re.compile(r"\w+", re.UNICODE)
# ASCII letters only — the numerator of the letter-ratio floor (see below).
LETTERS_RE = re.compile(r"[A-Za-z]")
# Letter-ratio floor: keep a span only if ASCII letters are >= this fraction of
# its total characters (spaces included in the denominator). A sentence must
# clear this AND one of the two gate rules below. Tuned on sentences.parquet
# (8.7M rows): below 0.35 the band is ~99% citation/OJ-legal/DOI/date fragments
# that senter chopped off; at 0.35 we accept losing a few number-dense stats
# sentences (often duplicated boilerplate) to clear that trash. Spaces stay in
# the denominator on purpose — prose carries many word-gaps, so it scores high,
# while number/punctuation runs score low. Doubles as a stray-non-English filter
# (this layer is English-only). NOT a boilerplate-dedup; that's a separate gate.
LETTER_RATIO_MIN = 0.35
# Terminal punctuation: . ? ! with optional closing quote/bracket.
_TERM_RE = re.compile(r"""[.?!][)"'”’\]]*$""")
# Last real char is a letter (single-sentence list-item relaxation).
ENDS_LETTER = re.compile(r"[A-Za-z][\"'”’)\]]*$")
# Head's first real letter is lowercase (page-break rejoin signal).
LOWER_START = re.compile(r"^[\"'(\[]*[a-z]")
LIST_MIN_WORDS = 7  # single-sentence list-item word floor

# Leading list-marker zone, stripped to the first real content char:
#   - md bullets ("- " "* " "• ") and numbered ("N. "), TRAILING SPACE required
#     so a minus sign ("-90% fee") survives;
#   - checkboxes ([ ] / [x]);
#   - PUA glyphs U+E000–U+F8FF (docling's failed Symbol/Wingdings bullet markers),
#     incl. the Symbol-space;
#   - leading whitespace.
# Only the LEADING zone is touched — mid-text PUA ("Aβ", "µM", "≥") is content
# and is left for the upstream Symbol->Unicode mapping (separate handoff task).
_LIST_LEAD_RE = re.compile(
    "^(?:[-*•]\\s+|\\d+\\.\\s+|\\[[ xX]?\\]|[-]+|\\s+)+"
)

_N_PROCESS = os.cpu_count() or 1
# See prose_filters for the full rationale: n_process>1 forks a worker pool per
# .pipe() call, and on macOS spawn each worker re-materializes the model (~12s vs
# ~20ms for a handful of texts). The full-corpus sentence build pipes thousands at
# once and benefits; the updater segments ONE doc's texts and must not pay that.
# Below this batch size, stay single-process. Output is identical either way.
_N_PROCESS_MIN_BATCH = 500


# ── Stage-E polish markers (see strip_sentence_lead) ─────────────────────────
# PUA range U+E000–U+F8FF = docling's failed Symbol/Wingdings bullet glyphs.
_PUA_LO, _PUA_HI = "\ue000", "\uf8ff"
# Bullet glyphs counted as markers even with NO following space ("-50%", "*In").
_NOSPACE_MARKERS = set("-*•●▪‣⁃·")
# Leading chars that are CONTENT and must never be stripped: comparison/dosing
# symbols and sentence-opening quotes/brackets.
_PROTECTED_LEAD = set("≥≤±<>\"'([«")
_MAX_LEAD = 5  # only strip if real content begins within the first 5 chars
# Leading bracketed enumerator: single ASCII letter (a) or roman numeral (iii),
# closed and followed by whitespace. Numbers/abbrevs/stats deliberately excluded.
_ENUM_RE = re.compile(r"^[(\[](?:[A-Za-z]|[ivxlcdmIVXLCDM]{1,4})[)\]]\s")


# ── Pure-string helpers (no POS / model) ─────────────────────────────────────

def n_words(text: str) -> int:
    return len(WORD_RE.findall(text))


def letter_ratio(text: str) -> float:
    """ASCII letters / total characters (spaces included). 0.0 for empty text."""
    if not text:
        return 0.0
    return len(LETTERS_RE.findall(text)) / len(text)


def _strip_list_lead(line: str) -> str:
    """Strip the leading marker zone (whitespace/bullets/numbers/checkbox/PUA)."""
    return _LIST_LEAD_RE.sub("", line).strip()


def _sig_text(txt: str) -> dict:
    return {"n_words": n_words(txt), "ends_term": bool(_TERM_RE.search(txt))}


def _is_pua(ch: str) -> bool:
    return _PUA_LO <= ch <= _PUA_HI


def strip_sentence_lead(txt: str) -> str:
    """Stage E: strip a leading list/bullet/enumerator marker. Polish, never filters.

    Runs post-gate on non-table candidates, catching what the pre-senter list-only
    _strip_list_lead misses: paragraph-block bullets, doubled
    markers ('- -You'), mojibake-bullet starts ('♣ '/'θ '/'¬ '), and senter-split
    leftovers. Two recognizers, tried in order:

      1. Bracketed enumerator: leading '(a)'/'(iii)' (single ASCII letter or roman,
         followed by space). Numbers '(3)'/'(2012)', abbrevs '(RAAS)', and stats
         '[0.6%]' are NOT enumerators and fall through unchanged.
      2. Marker-run walk: consume whitespace, the no-space bullets, PUA, and any
         non-(ASCII-alnum) symbol immediately followed by whitespace (structural
         bullet). Stop at the first ASCII alnum, a _PROTECTED_LEAD char, or an
         unrecognized symbol. Strip only if content begins within _MAX_LEAD chars.

    Protected leads (≥ ≤ ± < > and opening quotes/brackets) and unrecognized
    symbol starts (&lt;, /square4) are returned unchanged.
    """
    m = _ENUM_RE.match(txt)
    if m:
        return txt[m.end():].strip()
    i, n = 0, len(txt)
    while i < n:
        ch = txt[i]
        if ch in _PROTECTED_LEAD:
            break
        if ch.isspace():
            i += 1
            continue
        if ch.isascii() and ch.isalnum():
            break
        if ch in _NOSPACE_MARKERS or _is_pua(ch):
            i += 1
            continue
        if i + 1 < n and txt[i + 1].isspace():  # symbol + space = structural bullet
            i += 1
            continue
        break
    if i == 0 or i > _MAX_LEAD:
        return txt
    return txt[i:].strip()


def classify_sentence(txt: str, list_single: bool = False) -> tuple[bool, str]:
    """Return the gate decision and its first matching reason.

    A necessary letter-ratio floor (LETTER_RATIO_MIN), then the union of two
    rules (all judged from the string only):
      - Prose / table cells / multi-sentence list items: ends in .?! and >=4 words.
      - Single-sentence list items ONLY: the above OR ends on a letter with
        >=7 words (slide bullets aren't punctuated; length compensates).
    The rules are a UNION, not replacement — a properly-punctuated bullet still
    passes the first clause. Table cells deliberately do NOT get the list
    relaxation. The ratio floor applies to ALL spans (prose, list, table): it
    strips citation/legal/DOI/date fragments that otherwise satisfy a rule.
    """
    if letter_ratio(txt) < LETTER_RATIO_MIN:
        return False, "low_letter_ratio"
    s = _sig_text(txt)
    if s["ends_term"]:
        if s["n_words"] >= 4:
            return True, "keep_terminal"
        return False, "punctuated_too_short"
    if not list_single:
        return False, "missing_terminal_punctuation"
    if s["n_words"] < LIST_MIN_WORDS:
        return False, "unpunctuated_list_too_short"
    if not ENDS_LETTER.search(txt):
        return False, "invalid_unpunctuated_list_ending"
    return True, "keep_unpunctuated_list"


def keep_sentence(txt: str, list_single: bool = False) -> bool:
    """Return whether a span passes the sentence gate."""
    return classify_sentence(txt, list_single)[0]


# ── spaCy load + batch segmentation ──────────────────────────────────────────

def load_nlp():
    """The settled sentence-stage load: senter (tok2vec-only), everything else off.

    senter is the boundary tagger — it handles doses/ranges/decimals/i.e./e.g.
    The parser stays disabled so it can't override senter's boundaries; tagger +
    attribute_ruler are off because the gate is pure string heuristics (no POS).
    tok2vec-only is markedly faster across 68k docs.

    Known caveat (acceptable for v1): senter false-splits on
    abbreviation-before-token (`Fig. | 3`, `Ph. Eur. |`, `approx. | 3.5`). Add an
    abbreviation guard or PySBD fallback later if pharma spot-checks demand it.
    """
    nlp = spacy.load(
        "en_core_web_sm",
        disable=["ner", "lemmatizer", "parser", "tagger", "attribute_ruler"],
    )
    nlp.enable_pipe("senter")
    return nlp


def segment_texts_batch(nlp, texts, batch_size: int = 256) -> dict:
    """Segment many block-texts in one nlp.pipe pass; return {text: [sentences]}.

    The return is a dedup cache: identical strings map to one segmentation (senter
    is deterministic and the gate is pure, so this is safe and exploited for
    speed). Texts over nlp.max_length are not piped (would crash n_process>1
    subprocesses) and map to a single unsplit span [text] — the gate usually drops
    these, and block-texts are small so this is rare. Mirrors
    prose_filters._batch_spacy's max-length guard.
    """
    uniq = list(dict.fromkeys(texts))  # dedup, preserve order
    if not uniq:
        return {}

    max_len = nlp.max_length
    safe = [t for t in uniq if len(t) <= max_len]
    cache = {t: [t] for t in uniq if len(t) > max_len}

    n_proc = _N_PROCESS if len(safe) >= _N_PROCESS_MIN_BATCH else 1
    for text, doc in zip(safe, nlp.pipe(safe, batch_size=batch_size, n_process=n_proc)):
        cache[text] = [s.text.strip() for s in doc.sents if s.text.strip()]
    return cache


def _sents(nlp, text):
    """Single-text segmentation fallback (cache miss, e.g. a rejoined string)."""
    return [s.text.strip() for s in nlp(text).sents if s.text.strip()]


# ── The per-doc walk (cell 8, parameterized on a `segment` callable) ─────────
#
# `segment(text) -> list[str]` lets the builder hit a batch cache for bulk
# block-texts and fall back to live nlp for the rare rejoined string. Pass
# `lambda t: _sents(nlp, t)` for the un-batched path.

def rejoin_prose(blocks, segment):
    """Merge page-break splits across consecutive PARAGRAPH blocks, in place.

    If block N's last sentence is a gate-reject lacking terminal punctuation and
    block N+1 starts lowercase, and tail+head re-segments to exactly one
    gate-passing sentence, fold the head into N and drop it from N+1. The rescued
    sentence pins to block N (where it starts). Paragraphs only — not list/table.
    """
    for i in range(len(blocks) - 1):
        a, b = blocks[i], blocks[i + 1]
        if a["kind"] != "paragraph" or b["kind"] != "paragraph":
            continue
        if not a["candidates"] or not b["candidates"]:
            continue
        tail = a["candidates"][-1]["text"]
        if keep_sentence(tail) or _TERM_RE.search(tail):
            continue
        head = b["candidates"][0]["text"]
        if not LOWER_START.match(head):
            continue
        joined = f"{tail} {head}".strip()
        js = segment(joined)
        if len(js) == 1 and keep_sentence(js[0]):
            a["candidates"][-1] = {
                "text": js[0],
                "list_single": False,
                "rejoined_from": [tail, head],
                "table_cell_index": None,
            }
            b["candidates"].pop(0)


def _section_blocks(section, segment):
    """Kept sentence-bearing blocks of one section, in pinned order.

    Each candidate carries text, list-rule eligibility, and optional rejoin
    provenance and an optional table-cell pointer. List bullets have their leading
    marker zone (incl. PUA) stripped. block_index is the block's exact position in
    the stored Level 3 section array, so skipped headings and dropped blocks leave
    intentional gaps.
    """
    blocks = []
    for bi, block in enumerate(section["blocks"]):
        if block["decision"] != "keep":
            continue
        if block["kind"] == "table":
            cells = block.get("linearized", [])
            if not cells:
                continue
            candidates = []
            for cell_index, cell in enumerate(cells):
                candidates.extend(
                    {
                        "text": s,
                        "list_single": False,
                        "rejoined_from": None,
                        "table_cell_index": cell_index,
                    }
                    for s in segment(cell["text"])
                )
            blocks.append({"bi": bi, "kind": "table", "is_table": True,
                           "candidates": candidates})
        elif block["kind"] == "list":
            candidates = []
            for line in block["content"].split("\n"):
                item = _strip_list_lead(line)
                if not item:
                    continue
                isents = segment(item)
                candidates.extend(
                    {
                        "text": s,
                        "list_single": len(isents) == 1,
                        "rejoined_from": None,
                        "table_cell_index": None,
                    }
                    for s in isents
                )
            blocks.append({"bi": bi, "kind": "list", "is_table": False,
                           "candidates": candidates})
        elif block["kind"] == "paragraph":
            candidates = [
                {
                    "text": s,
                    "list_single": False,
                    "rejoined_from": None,
                    "table_cell_index": None,
                }
                for s in segment(block["content"])
            ]
            blocks.append({"bi": bi, "kind": "paragraph", "is_table": False,
                           "candidates": candidates})
    return blocks


def build_doc_rows(record, segment) -> list:
    """Build retained and rejected post-rejoin sentence-candidate rows.

    block_index points directly into the Level 3 section's stored blocks array.
    candidate_index covers every final candidate; sent_index covers retained
    candidates only. Retained prose gets within-section context and retained table
    candidates get within-cell context. Rejected candidates remain null. Catalog
    columns are stamped by the caller.
    """
    out = []
    for section in record["sections"]:
        so = section["order"]
        header = section.get("header")
        blocks = _section_blocks(section, segment)
        rejoin_prose(blocks, segment)
        for blk in blocks:
            si = 0
            for ci, candidate in enumerate(blk["candidates"]):
                txt = candidate["text"]
                keep, reason = classify_sentence(
                    txt, list_single=candidate["list_single"]
                )
                clean = txt if blk["is_table"] else strip_sentence_lead(txt)
                out.append({
                    "section_order": so,
                    "section_header": header,
                    "block_index": blk["bi"],
                    "table_cell_index": candidate["table_cell_index"],
                    "candidate_index": ci,
                    "sent_index": si if keep else None,
                    "text": clean,
                    "prev_sent": None,
                    "next_sent": None,
                    "is_table": blk["is_table"],
                    "n_words": n_words(clean),
                    "keep": keep,
                    "decision_reason": reason,
                    "rejoined_from": candidate["rejoined_from"],
                })
                if keep:
                    si += 1

    retained = [row for row in out if row["keep"]]
    for left, right in pairwise(retained):
        if (left["section_order"] != right["section_order"]
                or left["is_table"] != right["is_table"]):
            continue
        if left["is_table"] and (
            (left["block_index"], left["table_cell_index"])
            != (right["block_index"], right["table_cell_index"])
        ):
            continue
        left["next_sent"] = right["text"]
        right["prev_sent"] = left["text"]
    return out
