# `s4_build_sentences.py` workflow

[`s4_build_sentences.py`](../s4_build_sentences.py) converts kept content from judged section records into per-document candidate-audit Parquet files keyed by `row_hash`. Every final post-rejoin candidate is stored with its keep/drop decision and first decision reason; retained rows also receive neighboring-sentence context. Existing outputs are skipped so interrupted runs can resume.

```text
Command line
uv run python s4_build_sentences.py [--limit N] [--batch-size N]
                         │
                         ▼
            ┌──────────────────────────────┐
            │ Check the sections and       │
            │ catalog inputs               │
            └──────────────┬───────────────┘
                           │
                           ▼
            ┌──────────────────────────────┐
            │ Load catalog metadata and    │
            │ find section records without │
            │ matching sentence output     │
            └──────────────┬───────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│ For each pending document                                  │
│                                                            │
│ Select blocks marked keep from every section, then prepare │
│ text (the parent section decision is not reapplied):       │
│                                                            │
│ • paragraph → use the block content                        │
│ • list → use each non-empty item after stripping its       │
│   marker                                                   │
│ • table → use each linearized cell's source text; retain   │
│   its exact linearized-array index separately              │
└──────────────────────────────┬─────────────────────────────┘
                               │
                               ▼
┌────────────────────────────────────────────────────────────┐
│ Determine candidate sentence boundaries                    │
│                                                            │
│ • spaCy senter supplies the boundaries for paragraph,      │
│   list, and raw table-cell text; the parser is disabled    │
│ • for consecutive paragraph blocks, repair a likely page   │
│   break only when the rejected tail is unpunctuated, the   │
│   next head starts lowercase, and senter returns one       │
│   joined sentence that passes the retention tree below     │
│ • replace a successful pair with the joined candidate and  │
│   retain both exact source spans in rejoined_from          │
└──────────────────────────────┬─────────────────────────────┘
                               │
                               ▼
┌────────────────────────────────────────────────────────────┐
│ Decide whether to keep each candidate sentence             │
│                                                            │
│ ASCII-letter ratio below 35%?                              │
│ ├── yes → DROP  low_letter_ratio                           │
│ └── no → ends in .?! plus accepted closers?                │
│           ├── yes + at least 4 words                       │
│           │        → KEEP  keep_terminal                   │
│           ├── yes + fewer than 4 words                     │
│           │        → DROP  punctuated_too_short            │
│           └── no → single-sentence list item?              │
│                    ├── no → DROP                           │
│                    │        missing_terminal_punctuation   │
│                    ├── fewer than 7 words → DROP           │
│                    │        unpunctuated_list_too_short    │
│                    ├── invalid ending → DROP               │
│                    │        invalid_unpunctuated_          │
│                    │        list_ending                    │
│                    └── ends in a letter → KEEP             │
│                             keep_unpunctuated_list         │
│                                                            │
│ The last branch rescues long list items that omit final    │
│ punctuation but otherwise read as complete sentences.      │
└──────────────────────────────┬─────────────────────────────┘
                               │
                               ▼
┌────────────────────────────────────────────────────────────┐
│ For every final candidate                                  │
│                                                            │
│ • strip remaining leading markers from non-table text;     │
│   table candidates remain exact source spans               │
│ • retain exact Level 3 block_index and table_cell_index    │
│ • assign candidate_index across all block candidates       │
│ • assign sent_index across kept candidates; null on drops  │
│ • keep decision_reason and optional rejoined_from          │
│ • add kept-only prev/next context within each section for  │
│   non-table text and within each cell for table text       │
│   (null on dropped candidates)                             │
│ • add text_hash; add context_hash on kept candidates       │
│ • attach catalog fields                                    │
└──────────────────────────────┬─────────────────────────────┘
                               │
                               ▼
            ┌──────────────────────────────┐
            │ Write the document's Parquet │
            │ atomically; record failures  │
            │ and continue with other docs │
            └──────────────┬───────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│ 04_sentences/                                              │
│                                                            │
│ └── {row_hash}.parquet                                     │
│                                                            │
│ logs/sentences_failed.json  (when failures occur)          │
└────────────────────────────────────────────────────────────┘
```
