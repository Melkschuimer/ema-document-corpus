# `s0_build_catalog.py` workflow

[`s0_build_catalog.py`](../s0_build_catalog.py) converts EMA's source catalog into the Level 0 identity spine. It adds a deterministic `row_hash` to every catalog row, preserves the source JSON, and records the provenance and integrity of the resulting catalog.

```text
Command line
python s0_build_catalog.py [INPUT_JSON] [-o OUT_DIR]
                         │
                         ▼
            ┌──────────────────────────────┐
            │ Resolve paths and create     │
            │ output directory             │
            └──────────────┬───────────────┘
                           │
                           ▼
            ┌──────────────────────────────┐
            │ Read EMA source JSON         │
            └──────────────┬───────────────┘
                           │
                           ▼
            ┌──────────────────────────────┐
            │ For each catalog row:        │
            │                              │
            │ • compute row_hash           │
            │ • track duplicate hashes     │
            │ • write one JSONL line       │
            └──────────────┬───────────────┘
                           │
                           ▼
            ┌──────────────────────────────┐
            │ Copy source JSON to output   │
            │ directory                    │
            └──────────────┬───────────────┘
                           │
                           ▼
            ┌──────────────────────────────┐
            │ Write metadata about the     │
            │ source, output, provenance,  │
            │ integrity, and row counts    │
            └──────────────┬───────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────┐
│ 00_catalog/                                    │
│                                                │
│ ├── catalog.jsonl                              │
│ ├── catalog.meta.json                          │
│ └── <original source filename>.json            │
└────────────────────────────────────────────────┘
```

## Rebuilding Level 0 from a released snapshot

The copy of the source JSON inside `00_catalog/` is the exact input the released catalog was built from; its SHA-256 is recorded as `source_sha256` in `catalog.meta.json`. To reproduce Level 0, pass that copy explicitly (the default input path is the file `update_dataset.py` fetches into the repository root):

```bash
python s0_build_catalog.py 00_catalog/documents_all_en_only_en.json -o <OUT_DIR>
```
