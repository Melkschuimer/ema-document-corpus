<div align="left">

<img src="logo/Artboard.png" alt="EMA Document Corpus" width="450">

### A corpus of all documents published on the European Medicines Agency website

68,807 documents processed into a single textual resource for regulatory-science research

</div>

<br>

The European Medicines Agency (EMA) regularly
[publishes a JSON catalog](https://www.ema.europa.eu/en/about-us/about-website/download-website-data-json-data-format)
of documents available through its website; this repository provides the code and
data artifacts that turn that catalog into a research-ready corpus.

EMA's documents are public, but not readily usable as a corpus at scale. Downloads
are heavily rate-limited, source files come in different formats, and their contents
require substantial extraction and cleaning. This project provides linked
representations of the cataloged documents at multiple processing levels: original
files, Markdown, structured sections, clean text, and individual sentences.
Researchers can therefore focus on analysis rather than data acquisition and
preprocessing.

[![Data DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.25385985.svg)](https://doi.org/10.5281/zenodo.25385985)

The current release, version 2026.09, is built from EMA's catalog of
28 September 2026 and is archived on Zenodo:
https://doi.org/10.5281/zenodo.25385985.

<br>

## Dataset levels

The release is organized into the following numbered processing levels:

| Level | Artifact | Built from | Contents |
|---|---|---|---|
| **0** | `00_catalog/catalog.jsonl` | EMA's published catalog JSON | EMA's JSON catalog written as JSONL with a `row_hash` added to each row to identify it downstream. |
| **1** | `01_raw_files/{row_hash}.{ext}` | Document URLs in Level 0 | The original PDFs and Office documents downloaded from EMA and named with their catalog `row_hash`. |
| **2** | `02_docling_markdown/{row_hash}.md` | Supported documents in Level 1 | Markdown produced directly by Docling, before corpus-specific cleaning or filtering. |
| **3** | `03_sections/{row_hash}.json` | Markdown in Level 2 | A JSON representation of each document containing its segments (e.g., headings, paragraphs, lists, tables, footers, titles), along with keep/drop filtering decisions for each. |
| **3p** | `03p_clean_markdown/{row_hash}.md` | Section records in Level 3 | Clean document-level Markdown projected from the blocks retained in Level 3. |
| **4** | `04_sentences/{row_hash}.parquet` | Section records in Level 3 | One Parquet file per document containing every sentence and its keep/drop decision + reason. |
| **4p** | `04p_sentences_packed/sentences.parquet` | Retained rows in Level 4 | The kept sentences from level 4 in a single Parquet + a provenance sidecar. |


The data levels are archived on
[Zenodo](https://doi.org/10.5281/zenodo.25385985), one zip per level, named
`ema-document-corpus_2026.09_level-N_<name>.zip`. A preview zip holds all levels
for 100 documents. Download only the levels you need and unzip them into the
repository root, so that the scripts and notebooks find them next to the code:

```bash
unzip 'ema-document-corpus_2026.09_level-*.zip' -d path/to/ema-document-corpus
```

Each zip also adds a license notice and a checksum file for its level
(`NOTICE_level-N.txt`, `SHA256SUMS_level-N.txt`) to the root:

```text
ema-document-corpus/
├── 00_catalog/
├── 01_raw_files/
├── ...
├── 04p_sentences_packed/
├── NOTICE_level-0.txt
├── SHA256SUMS_level-0.txt
└── ...
```

`00_catalog/` also contains the EMA source JSON that the released catalog was
built from.

<br>

## The key: `row_hash`

Each row in EMA's catalog receives a 16-character `row_hash`. You can use this key
to move from any section or sentence back to the clean text, original file, catalog
metadata, and EMA source URL.

```text
   ┌──────────┐                                                  ┐
   │          │    Hash:  83d4b7a19c6e02f5                       │
   │   DOC    │    Title: Guideline on biomarkers                ├── one catalog row
   │          │    Date:  2024-02-15                             │
   │          │    Type:  scientific-guideline                   │
   └───┬──────┘                                                  ┘
       │
       ├── 01_raw_files/83d4b7a19c6e02f5.pdf                      raw source document
       │
       ├── 02_docling_markdown/83d4b7a19c6e02f5.md                uncleaned Docling conversion
       │
       ├── 03_sections/83d4b7a19c6e02f5.json                      JSON representation with cleaning decisions
       │
       ├── 03p_clean_markdown/83d4b7a19c6e02f5.md                 clean Markdown
       │
       ├── 04_sentences/83d4b7a19c6e02f5.parquet                  sentence candidates and decisions
       │
       └── 04p_sentences_packed/sentences.parquet                 retained sentences in one corpus-wide table
           where row_hash = 83d4b7a19c6e02f5
```

<br>

## Usage examples by level

Examples use pandas, DuckDB, and SQLite FTS5 where each fits naturally. Install
the required packages into your virtual environment:

```bash
uv pip install pandas pyarrow duckdb
```

### Level 0 (catalog) — Get all press releases from 2007

```python
import pandas as pd

# Load the catalog into a DataFrame
catalog = pd.read_json("00_catalog/catalog.jsonl", lines=True)

# Select press releases first published in 2007
press_releases_2007 = catalog[
    catalog["type"].eq("press-release")
    & catalog["first_published_date"].str.startswith("2007-")
]

print(press_releases_2007[["name", "first_published_date", "document_url"]])
```

```sql
-- DuckDB
SELECT name, first_published_date, document_url
FROM read_json_auto(
    '00_catalog/catalog.jsonl',
    format = 'newline_delimited',
    sample_size = -1
)
WHERE type = 'press-release'
  AND first_published_date >= '2007-01-01'
  AND first_published_date < '2008-01-01';
```

### Level 1 (raw files) — Export the documents for one medicinal product

Level 1 files use `row_hash` as their filename stem. This example copies all
documents for Keytruda into one folder and restores their filenames from the EMA
URLs.

```python
import shutil
from pathlib import Path
from urllib.parse import urlparse

import pandas as pd

# Find documents linked to Keytruda by product number
catalog = pd.read_json("00_catalog/catalog.jsonl", lines=True)
product = catalog[catalog["ema_product_number"] == "EMEA/H/C/003820"]
output_dir = Path("keytruda_raw_files")
output_dir.mkdir(exist_ok=True)

# Map each wanted row hash to its raw file
wanted = set(product["row_hash"])
raw_files = {
    path.stem: path
    for path in Path("01_raw_files").iterdir()
    if path.is_file() and path.stem in wanted
}

# Copy each file into the output folder under its original filename
for row in product.itertuples():
    source = raw_files.get(row.row_hash)
    if source is None:
        continue
    filename = Path(urlparse(row.document_url).path).name
    shutil.copy2(source, output_dir / filename)
```

### Level 2 (Docling Markdown) — Search the converted PDF collection

Most catalog entries are PDFs. This example searches their direct Docling
conversions for documents that discuss shortages together with manufacturing or
supply, while excluding COVID-related material.

For repeated searches, build a reusable SQLite FTS5 index through Python's
standard-library `sqlite3` module:

```python
import sqlite3
from pathlib import Path

import pandas as pd

# Find catalog rows whose source documents are PDFs
catalog = pd.read_json("00_catalog/catalog.jsonl", lines=True)
pdf_hashes = set(
    catalog.loc[
        catalog["document_url"].str.lower().str.endswith(".pdf"),
        "row_hash",
    ]
)
markdown_dir = Path("02_docling_markdown")

# Build a reusable full-text index from their Markdown
db = sqlite3.connect("ema_text_search.sqlite")
db.execute("DROP TABLE IF EXISTS documents")
db.execute("""
    CREATE VIRTUAL TABLE documents
    USING fts5(row_hash UNINDEXED, text)
""")

db.executemany(
    "INSERT INTO documents VALUES (?, ?)",
    (
        (path.stem, path.read_text(encoding="utf-8"))
        for path in markdown_dir.glob("*.md")
        if path.stem in pdf_hashes
    ),
)
db.commit()

# Search the index and return highlighted context
hits = pd.read_sql_query(
    """
    SELECT
        row_hash,
        snippet(documents, 1, '[', ']', ' … ', 20) AS snippet
    FROM documents
    WHERE documents MATCH ?
    ORDER BY rank
    """,
    db,
    params=("shortage* AND (manufacturing OR supply) NOT covid",),
)

# Attach catalog metadata to the search results
hits = hits.merge(
    catalog[["row_hash", "name", "type", "document_url"]],
    on="row_hash",
)
```

For a one-off scan, DuckDB can read the Markdown files directly and join them to
the current catalog:

```sql
WITH pdfs AS (
    SELECT
        *,
        '02_docling_markdown/' || row_hash || '.md' AS filename
    FROM read_json_auto(
        '00_catalog/catalog.jsonl',
        format = 'newline_delimited',
        sample_size = -1
    )
    WHERE ends_with(lower(document_url), '.pdf')
)
SELECT pdfs.row_hash, pdfs.name, pdfs.type, pdfs.document_url
FROM pdfs
JOIN read_text('02_docling_markdown/*.md') AS documents
    USING (filename)
WHERE documents.content ILIKE '%shortage%'
  AND (
      documents.content ILIKE '%manufacturing%'
      OR documents.content ILIKE '%supply%'
  )
  AND documents.content NOT ILIKE '%covid%';
```

### Level 3 (sections and blocks) — Find tables with “dose” in a column header

Level 3 stores tables as typed blocks and retains filtering decisions at both
section and block level. This example searches every table, including filtered
ones.

```python
import json
from pathlib import Path

import pandas as pd

catalog = pd.read_json("00_catalog/catalog.jsonl", lines=True)
matches = []

# Load each available Level 3 document record
for row in catalog.itertuples():
    path = Path("03_sections", f"{row.row_hash}.json")
    if not path.is_file():
        continue
    record = json.loads(path.read_text(encoding="utf-8"))

    # Find tables whose first Markdown row contains “dose”
    for section in record["sections"]:
        for block in section["blocks"]:
            if block["kind"] != "table":
                continue
            header = next(
                (line for line in block["content"].splitlines() if line.startswith("|")),
                "",
            )
            if "dose" in header.lower():
                # Keep the table with its source and filtering decisions
                matches.append(
                    {
                        "row_hash": row.row_hash,
                        "name": row.name,
                        "section": section["header"],
                        "section_decision": section["decision"],
                        "table_decision": block["decision"],
                        "table": block["content"],
                    }
                )

dose_tables = pd.DataFrame(matches)
```

### Level 3p (clean Markdown) — Load the cleaned EPAR assessment reports

```python
from pathlib import Path

import pandas as pd

# Select assessment reports from the catalog
catalog = pd.read_json("00_catalog/catalog.jsonl", lines=True)
epars = catalog[catalog["type"] == "assessment-report"].copy()
current = set(epars["row_hash"])

# Load the available cleaned Markdown by row hash
texts = pd.Series(
    {
        path.stem: path.read_text(encoding="utf-8")
        for path in Path("03p_clean_markdown").glob("*.md")
        if path.stem in current
    },
    name="text",
)

# Attach each text to its catalog record
epars = epars.join(texts, on="row_hash", how="inner")
```

### Level 4 (sentence candidates) — Audit sentence filtering decisions

Level 4 stores every final candidate evaluated after page-break rejoining. Within
each block, `candidate_index` numbers all candidates and nullable `sent_index`
numbers retained candidates only. `keep` records the outcome, and
`decision_reason` contains exactly one of the following values:

`block_index` is the exact zero-based index into the stored Level 3 section's
`blocks` array. For table candidates, nullable `table_cell_index` is the exact
index into that block's `linearized` array; it is null for paragraphs and lists.
Together with `row_hash` and `section_order`, these columns link a sentence back
to its source block or table cell without copying table labels into the sentence.

| Decision reason | Outcome | Meaning |
|---|---|---|
| `low_letter_ratio` | Drop | ASCII letters occupy less than 35% of the candidate. |
| `keep_terminal` | Keep | The candidate ends in `.?!` plus accepted closers and contains at least four Unicode word tokens. |
| `punctuated_too_short` | Drop | It has an accepted terminal ending but fewer than four tokens. |
| `missing_terminal_punctuation` | Drop | An ordinary candidate lacks accepted terminal punctuation. |
| `unpunctuated_list_too_short` | Drop | An unpunctuated single-sentence list item contains fewer than seven tokens. |
| `invalid_unpunctuated_list_ending` | Drop | A longer unpunctuated list item does not end in a letter plus accepted closers. |
| `keep_unpunctuated_list` | Keep | A single-sentence list item passes the relaxed seven-token ending rule. |

`rejoined_from` is null for ordinary candidates. For a repaired page-break split,
it contains the two exact source spans and the joined candidate replaces them as
one row. Residual leading-marker cleanup runs after classification for non-table
candidates. Table candidates are segmented, classified, and stored from the raw
linearized cell text; their row label and column header remain in Level 3 rather
than being folded into synthetic sentence text. Retained non-table sentences
receive neighboring retained sentences within the same section, while retained
table sentences receive neighbors only within the same cell. Rejected candidates
always have null context.

Two content hashes let a score or label be keyed on what a sentence says rather
than where it sits. Both are SHA-256 over the UTF-8 text exactly as stored,
truncated to 16 hexadecimal characters like `row_hash`. `text_hash` covers `text`
alone and is present on every candidate. `context_hash` covers `prev_sent`, `text`
and `next_sent` joined by the ASCII unit separator (U+001F), with a missing
neighbor written as an empty string; it is null on rejected candidates. Repeated
text shares a hash, so neither column identifies a row. In DuckDB:

```sql
SELECT
    substr(sha256(text), 1, 16) AS text_hash,
    substr(sha256(concat_ws(chr(31), coalesce(prev_sent, ''), text,
                            coalesce(next_sent, ''))), 1, 16) AS context_hash
FROM '04p_sentences_packed/sentences.parquet';
```

DuckDB can treat the per-document files as one audit dataset:

```sql
SELECT keep, decision_reason, count(*) AS candidates
FROM read_parquet('04_sentences/*.parquet', union_by_name = true)
GROUP BY keep, decision_reason
ORDER BY keep DESC, candidates DESC;
```

### Level 4p (retained sentences) — Embed scientific-guideline sentences with their neighbors

This example concatenates the previous and next sentence with each target sentence
before embedding. Level 4p already contains retained rows only, so no `keep`
filter is required. It carries the `text_hash` and `context_hash` columns
described under Level 4, both non-null.

```python
import pandas as pd
from sentence_transformers import SentenceTransformer

# Load scientific-guideline sentences with their neighbors
sentences = pd.read_parquet(
    "04p_sentences_packed/sentences.parquet",
    columns=["type", "prev_sent", "text", "next_sent"],
    filters=[("type", "==", "scientific-guideline")],
)

# Combine each target sentence with its local context
contexts = (
    "[PREVIOUS] " + sentences["prev_sent"].fillna("")
    + "\n[TARGET] " + sentences["text"]
    + "\n[NEXT] " + sentences["next_sent"].fillna("")
)

# Encode the contextualized sentences as embeddings
model = SentenceTransformer("sentence-transformers/all-MiniLM-L6-v2")
embeddings = model.encode(contexts.tolist(), show_progress_bar=True)
```

<br>

## Building the dataset

The [EMA document catalog JSON](https://www.ema.europa.eu/en/documents/report/documents-output-json-report_en.json)
lists the documents and their source URLs. The scripts in this repository download
those files and transform them into the dataset levels below.

```text
EMA source catalog JSON
              │
              │ s0_build_catalog.py
              ▼
┌───────────────────────────┐
│ 0   00_catalog/           │
└─────────────┬─────────────┘
              │
              │ s1_build_raw_files.py
              ▼
┌───────────────────────────┐
│ 1   01_raw_files/         │
└─────────────┬─────────────┘
              │
              │ s2_build_docling_markdown.py
              ▼
┌───────────────────────────┐
│ 2   02_docling_markdown/  │
└─────────────┬─────────────┘
              │
              │ s3_build_sections.py
              ▼
┌───────────────────────────┐
│ 3   03_sections/          │
└─────────────┬─────────────┘
              │
              ├───────────────────────────────┐
              │                               │
              │ s3p_build_clean_              │ s4_build_sentences.py
              │ markdown.py                   │
              ▼                               ▼
┌───────────────────────────┐   ┌───────────────────────────┐
│ 3p  03p_clean_markdown/   │   │ 4   04_sentences/         │
│     retained Markdown     │   │     candidate audit       │
└───────────────────────────┘   └─────────────┬─────────────┘
                                              │
                                              │ s4p_build_packed_sentences.py
                                              ▼
                              ┌───────────────────────────────┐
                              │ 4p  04p_sentences_packed/     │
                              │     retained sentences        │
                              └───────────────────────────────┘
```

The pipeline requires Python 3.11+ and uses
[`uv`](https://docs.astral.sh/uv/) for dependency management. Install the stage
extras and the English spaCy model from the repository root:

```bash
uv sync --extra cookies --extra docling --extra sections --extra sentences
uv run python -m spacy download en_core_web_sm
```

Each numbered script can run its stage independently. `s1_build_raw_files.py` and
`update_dataset.py` depend on `ema_cookies.py` and the optional `cookies` extra for
EMA clearance-cookie and challenge handling.

<br>

## Updating the dataset

`update_dataset.py` fetches the latest EMA catalog, identifies new or changed
rows, runs their documents through the required stages, commits the new catalog,
and rebuilds the packed sentence file. A dry run reports the catalog difference
and current processing coverage without modifying the numbered dataset artifacts.
Unless `--json PATH` is supplied, it still fetches the latest EMA source JSON and
writes it to `documents_all_en_only_en.json`:

```bash
uv run python update_dataset.py --dry-run
```

Run the update, or provide a catalog JSON downloaded separately:

```bash
uv run python update_dataset.py
uv run python update_dataset.py --json PATH
```

The public release does not include the original files (Level 1) of nine
document types that often contain third-party material (13,104 documents, 19.0%;
see the dataset README on Zenodo), although their text levels are included. To download those files from EMA as well, add
`--fetch-missing-raw`. It downloads every raw file missing from disk and leaves
the existing text artifacts unchanged. At the default pace this takes a little
over two days:

```bash
uv run python update_dataset.py --fetch-missing-raw
```

On the public release, a dry run lists the withheld raw files as missing, along
with some Level 2 files. Those Level 2 files belong to withheld documents in
formats that cannot be converted; the updater only recognizes them as
unsupported once their raw files are on disk.

The withheld types are listed in `WITHHELD_RAW_TYPES` in `pipeline_utils.py`.
When preparing a release, `withhold_raw_files.py` removes their original files
from a copy of `01_raw_files`. Without `--apply` it only reports what it would
delete, and it does not run on the working dataset:

```bash
uv run python withhold_raw_files.py RELEASE/01_raw_files
uv run python withhold_raw_files.py RELEASE/01_raw_files --apply
```

A from-scratch build takes days because EMA downloads must be paced and may
require solving a browser challenge. Routine updates only process new or changed
catalog rows. Work is resumable, writes are atomic, and the existing catalog
remains active until the changed documents have finished processing.

<br>

## Manuscript analyses

The [`manuscript/`](manuscript/) folder contains the notebooks and scripts behind
the figures, tables, and supplementary materials of the accompanying publication.
Their outputs are in [`manuscript/export/`](manuscript/export/). The notebooks read
the dataset levels from the repository root and can be run from the root or from
`manuscript/`:

```bash
uv sync --extra figures
uv run jupyter lab
```

The supplementary-material notebooks render their PDFs with a local Chrome or
Chromium installation. The reference-density analysis reads the committed output
of [`manuscript/extract_references.py`](manuscript/extract_references.py)
(`manuscript/reference_extraction/reference_spans.jsonl.gz`); rerunning the
extraction requires `uv sync --extra references` and preferably a GPU. The RWD/RWE
analysis also reads an export from the European Medicines Regulatory Database
(EMRD), reduced to the two columns it uses, in
[`manuscript/data/`](manuscript/data/).

<br>

## Citation, licenses, and limitations

If you use the corpus, cite the publication that describes it, listed on the
[Zenodo record](https://doi.org/10.5281/zenodo.25385985) under "Related works" as
"Is described by", and the dataset DOI for the exact version you used. To cite
this code, use [`CITATION.cff`](CITATION.cff) or GitHub's "Cite this repository".

The code is released under the [MIT license](LICENSE). The data levels are
licensed under CC BY 4.0, except the original files (Level 1) and EMA's catalog
JSON in Level 0, which are © European Medicines Agency and redistributed under
EMA's [legal notice](https://www.ema.europa.eu/en/about-us/about-website/legal-notice).
Each zip's `NOTICE_level-N.txt` gives the full terms. This project is not
affiliated with or endorsed by EMA.

Automated conversion can affect reading order, tables, filtering, and sentence
boundaries. Use the Level 1 source file to verify results that depend on exact
wording or layout.

<br>
