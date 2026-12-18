# `s2_build_docling_markdown.py` workflow

[`s2_build_docling_markdown.py`](../s2_build_docling_markdown.py) converts supported raw EMA documents into Docling markdown keyed by `row_hash`. Existing markdown is preserved so interrupted runs can resume; optional dry-run and calibration modes inspect pending work or compare fresh conversions with stored output.

```text
Command line
python s2_build_docling_markdown.py [conversion options]
                         │
                         ▼
            ┌──────────────────────────────┐
            │ Check the raw-file directory │
            │ and select the processing    │
            │ device                       │
            └──────────────┬───────────────┘
                           │
                           ▼
            ┌──────────────────────────────┐
            │ Find supported raw files     │
            │ without matching Docling     │
            │ markdown                     │
            └──────────────┬───────────────┘
                           │
                           ▼
            ┌──────────────────────────────┐
            │ For each pending document:   │
            │                              │
            │ • convert it with Docling    │
            │ • export markdown            │
            │ • write by row_hash          │
            └──────────────┬───────────────┘
                           │
                           ▼
            ┌──────────────────────────────┐
            │ Record conversion failures   │
            └──────────────┬───────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────┐
│ 02_docling_markdown/                           │
│                                                │
│ └── {row_hash}.md                              │
│                                                │
│ logs/convert_failed.json  (when needed)        │
└────────────────────────────────────────────────┘
```