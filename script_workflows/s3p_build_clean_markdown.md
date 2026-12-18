# `s3p_build_clean_markdown.py` workflow

[`s3p_build_clean_markdown.py`](../s3p_build_clean_markdown.py) projects the kept content in each sections record into clean Markdown keyed by `row_hash`. Existing outputs are skipped, so interrupted runs resume from the remaining records.

```text
Command line
python s3p_build_clean_markdown.py [--limit N]
                         │
                         ▼
            ┌──────────────────────────────┐
            │ Check the sections input and │
            │ create the output directory  │
            └──────────────┬───────────────┘
                           │
                           ▼
            ┌──────────────────────────────┐
            │ Find sections records        │
            │ without matching clean       │
            │ markdown                     │
            └──────────────┬───────────────┘
                           │
                           ▼
            ┌──────────────────────────────┐
            │ For each pending record:     │
            │                              │
            │ • read the judged sections   │
            │ • concatenate kept content   │
            │ • write markdown by row_hash │
            └──────────────┬───────────────┘
                           │
                           ▼
            ┌──────────────────────────────┐
            │ Report written and failed    │
            │ document totals              │
            └──────────────┬───────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────┐
│ 03p_clean_markdown/                            │
│                                                │
│ └── {row_hash}.md                              │
└────────────────────────────────────────────────┘
```