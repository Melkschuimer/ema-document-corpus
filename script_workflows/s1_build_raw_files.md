# `s1_build_raw_files.py` workflow

[`s1_build_raw_files.py`](../s1_build_raw_files.py) downloads cataloged EMA documents that are missing from the raw-file store. It uses the browser's EMA clearance cookie when required, stores documents by `row_hash`, and records failures so the run can be resumed.

```text
Command line
python s1_build_raw_files.py [--limit N] [--pace SECONDS]
                               │
                               ▼
            ┌────────────────────────────────────┐
            │ Read catalog and scan              │
            │ existing raw files                 │
            └──────────────────┬─────────────────┘
                               │
                               ▼
            ┌────────────────────────────────────┐
            │ Select pending catalog rows        │
            │ and load browser cookie            │
            └──────────────────┬─────────────────┘
                               │
                               ▼
            ┌────────────────────────────────────┐
            │ For each pending row:              │
            │                                    │
            │ • download and store file          │
            │ • cool down if rate limited        │
            │ • refresh cookie on challenge      │
            │ • record failures and pace         │
            └──────────────────┬─────────────────┘
                               │
                               ▼
┌────────────────────────────────────────────────┐
│ 01_raw_files/                                  │
│                                                │
│ └── {row_hash}.{ext}                           │
│                                                │
│ logs/                                          │
│                                                │
│ └── download_failed.json                       │
└────────────────────────────────────────────────┘
```

## Access and pacing

EMA serves documents behind an antibot gate. The user solves the challenge once in their own browser; the script reuses that browser's `ema_sg` clearance cookie ([`ema_cookies.py`](../ema_cookies.py)) and asks the user to solve the challenge again if the cookie stops working (HTTP 401/403).

The rate limit behaved like a token bucket in probes run during development: after an idle period, roughly 80–100 requests pass, after which capacity refills at about one request every 8–17 seconds. Every trip returned HTTP 429 (37 trips, no 403s). The script therefore waits a steady 15 seconds between requests (`--pace`) and pauses for 3 minutes after a 429. At this pace, downloading the full catalog from scratch takes about 12 days.
