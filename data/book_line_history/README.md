# Book line history (FanDuel / DraftKings / Underdog)

Append-only monthly parquet written by `scripts/archive_book_line_history.py`:

- `rungs_YYYY-MM.parquet` — every ladder rung snapshot
- `pp_same_line_YYYY-MM.parquet` — PP Standard/Goblin legs joined at the exact same line

Reference tape only. Softness summary: `data/reports/book_line_softness_latest.md`.

Parquet files are gitignored; regenerate via:

```powershell
.\scripts\run_book_line_capture.ps1 -Date YYYY-MM-DD
.\scripts\run_book_line_capture.ps1 -Date YYYY-MM-DD -SeedOnly
```

## Daily cadence (keep until ladders complete)

Soft-fail hooks on: 9PM day-ahead, MLB 11PM/12AM fill, 1AM, 5AM, and every refresh (8AM / 9AM / 10:30 / 1PM / 4:30).  
Last run stamp: `data/cache/last_book_line_capture.json`.

Turn off only after ladders are done:

```powershell
New-Item data\cache\book_line_capture_off.flag -ItemType File
# or: $env:PROPORACLE_BOOK_LINE_CAPTURE = "0"
```
