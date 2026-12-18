# `s3_build_sections.py` workflow

[`s3_build_sections.py`](../s3_build_sections.py) splits each Docling document into sections based on headings, then records keep/drop decisions for the sections and their blocks. A section contains a heading when present, plus paragraph/list, table, image, code, or formula blocks. Dropped sections skip detailed text-block checks, but their tables are still checked independently because a good table can survive inside a dropped section.

```text
Command line
python s3_build_sections.py [--limit N] [--batch-size N]
                         │
                         ▼
            ┌──────────────────────────────┐
            │ Check inputs, load catalog   │
            │ document types, and find     │
            │ documents still to process   │
            └──────────────┬───────────────┘
                           │
                           ▼
            ┌──────────────────────────────┐
            │ Split each document into     │
            │ sections based on headings   │
            └──────────────┬───────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│ For each section in the document                           │
│                                                            │
│ Usable content excludes headings, tables, and obvious      │
│ junk blocks.                                               │
│                                                            │
│ At least 15 usable words?                                  │
│ ├── no → DROP (thin)                                       │
│ └── yes → at least one paragraph/list block has 6+ words?  │
│           ├── no → DROP (no substantial block)             │
│           └── yes → ≤80 words and ≥30% metadata tokens?    │
│                    ├── yes → DROP (metadata-heavy)         │
│                    └── no → ≥6 paragraphs, with at least   │
│                             half containing ≤3 words?      │
│                             ├── yes → DROP (fragmented)    │
│                             └── no → at least 2% verbs?    │
│                                    ├── no → DROP: verbless │
│                                    └── yes → KEEP section  │
└──────────────────────────────┬─────────────────────────────┘
                               │
                               ▼
┌────────────────────────────────────────────────────────────┐
│ For each block in the kept section                         │
│                                                            │
│ Block type?                                                │
│ ├── image/code/formula → DROP by type                      │
│ ├── table → use the independent table tree below           │
│ ├── heading → decide after the other blocks                │
│ └── paragraph/list → was the section kept?                 │
│                       ├── no → DROP: section_discarded     │
│                       └── yes → are all lines junk?        │
│                                  ├── yes → DROP            │
│                                  └── no → KEEP             │
└──────────────────────────────┬─────────────────────────────┘
                               │
                               ▼
┌────────────────────────────────────────────────────────────┐
│ For each table, regardless of the section decision         │
│                                                            │
│ Enough usable text remains after size and cell checks?     │
│ ├── no → DROP                                              │
│ └── yes → mostly non-English across 3+ checked cells?      │
│           ├── yes → DROP                                   │
│           └── no → at least one prose-like cell and        │
│                    enough prose in the table overall?      │
│                    ├── no → DROP                           │
│                    └── yes → KEEP; linearize prose cells   │
└──────────────────────────────┬─────────────────────────────┘
                               │
                               ▼
┌────────────────────────────────────────────────────────────┐
│ Finish each section                                        │
│                                                            │
│ • keep the heading if any content block was kept           │
│ • otherwise drop the heading                               │
│ • move tables to the end and retain their source order     │
│ • retain the independent section and block decisions       │
└──────────────────────────────┬─────────────────────────────┘
                               │
                               ▼
┌────────────────────────────────────────────────────────────┐
│ 03_sections/                                               │
│                                                            │
│ └── {row_hash}.json                                        │
│                                                            │
│ logs/sectioning_failed.json  (when failures occur)         │
└────────────────────────────────────────────────────────────┘
```