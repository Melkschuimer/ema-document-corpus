# `s4p_build_packed_sentences.py` workflow

[`s4p_build_packed_sentences.py`](../s4p_build_packed_sentences.py) selects the per-document Level 4 candidate-audit files referenced by the current catalog, filters retained rows, and packs the 16 consumer columns into one dataset. It rebuilds only when the output is stale or `--force` is supplied; `--check` reports the same staleness test without writing.

```text
Command line
uv run python s4p_build_packed_sentences.py [--force] [--check]
                              │
                              ▼
                 ┌──────────────────────────────┐
                 │ Check the catalog and        │
                 │ per-document sentence        │
                 │ inputs                       │
                 └──────────────┬───────────────┘
                                │
                                ▼
                 ┌──────────────────────────────┐
                 │ Select and sort sentence     │
                 │ files referenced by the      │
                 │ current catalog              │
                 └──────────────┬───────────────┘
                                │
                                ▼
                 ┌──────────────────────────────┐
                 │ Check whether the packed     │
                 │ output needs rebuilding;     │
                 │ otherwise report and stop    │
                 └──────────────┬───────────────┘
                                │
                                ▼
                 ┌──────────────────────────────┐
                 │ Validate the Level 4 audit   │
                 │ schema; stop on legacy or    │
                 │ mixed-schema input           │
                 └──────────────┬───────────────┘
                                │
                                ▼
                 ┌──────────────────────────────┐
                 │ Filter keep = true and       │
                 │ project the 16 consumer      │
                 │ sentence columns             │
                 └──────────────┬───────────────┘
                                │
                                ▼
                 ┌──────────────────────────────┐
                 │ Stream retained rows, then   │
                 │ write source count, retained │
                 │ row count, and integrity     │
                 │ metadata                     │
                 └──────────────┬───────────────┘
                                │
                                ▼
┌────────────────────────────────────────────────┐
│ 04p_sentences_packed/                          │
│                                                │
│ ├── sentences.parquet                          │
│ └── sentences_packed.meta.json                 │
└────────────────────────────────────────────────┘
```