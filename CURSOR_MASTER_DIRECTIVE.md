# PropORACLE CURSOR MASTER DIRECTIVE

Issued 2026-10-31. Owner: Cursor. Reviewer: Claude.

## 1a — Pick types (Kevin, 2026-10-31)

Demons are pulled with Standards for **ALL sports**. Three books per sport: **Standard**, **Goblin**, **Demon**.

- Demons are **More only** (Over side). Never list a Demon as Under.
- Same L5/L10 gates, ranking, and columns as Standard (add `pick_type` + Demon `line`; show `std_line` when a Standard twin exists).
- Demon lists and tickets every day even when short/empty — report the funnel, never silently skip.
- Tickets: Demon-only under `outputs/<date>/tickets/<sport>_demon/`, sizes 2–6, same one-player / max-2-legs-per-game rules.
- Best-of-the-day runs a **Demon pass**. Every Demon leg: `Demon, unconfirmed edge` + actual Demon line.
- Board fetch must keep Demon rows. Do not filter Demons out at step1/step8. Route them to Demon lists (no `dropped_demon`).
- Still off tickets: NFL Goblins, Longest, Shortest, saves, fantasy, combos.

## 1b — Rule priority (Kevin)

Section-2 checks are **labels and report items, not blockers**.
Build lists and tickets for every sport with a **run-date board** and a game log with L5/L10 from that log (never the board's own L5).
Failed checks → tags on legs and ticket headers (e.g. `UNVERIFIED L5, pre-patch mismatch 68%`).
Skip a sport only when L5/L10 cannot be computed (no board for run date, no game log, or no played games in window).

## Lists

- Standard O/U one list; Goblin More-only; Demon More-only — separate books.
- L5/L10 from game log. L10 gate on **5/5, 4/5+, Goblin, and Demon**: NBA ≥8/10 (n≥10); else ≥80% with n≥7.
- Exclude Longest / Shortest / Combo / saves / odd lines / n&lt;5 L5 (Demons are **not** excluded — own book).
- Tip filter: drop started or within 30 minutes — re-run immediately before every ticket build.
- Rank: L10 hits → Model (NBA) / Score (other) → L5. Never sort Score against Model across sports.

## Tickets (Kevin)

Sizes 2–6 from pairs. One player per ticket. Max 2 legs/game. No repeated leg same size.
Overs stay, labeled `unconfirmed edge` (Demons: `Demon, unconfirmed edge`). BOTD = top 3 per sport 5/5, alternate sports, with check tags — Standard, Goblin, and Demon passes.
Off tickets: NFL Goblins, Longest, Shortest, saves, fantasy, combos. **Demons are ON.**

## Boards

Use the board for the **run date only**. Stale tip boards (wrong modal date) → skip sport and say so.
NFL: freeze board before **1 PM ET Sunday**. Morning run rebuilds NFL — do not rely on night-before preview alone.
Keep Demon rows on the board; list rebuild routes them to `<sport>_demon_*.csv`.

## NFL Standard — Claude hand builder (until prop map is folded in)

WO pipeline NFL Standard is often **empty** (props unmapped → no game-log L5/L10). That is a known gap, not a clean slate.

**Use Claude’s hand tickets for NFL Standard**, not empty `tickets/nfl_standard/`:

- `outputs/<date>/claude_NFL_STANDARD_TICKETS_<date>.md`
- Lists: `outputs/<date>/ranked/claude_nfl_standard_*.csv`
- Builder copy: `scripts/claude_nfl/` (README there). Fold prop mapping into the pipeline when tokens allow; until then Claude rebuilds on request.

**~11:30 AM ET:** Kevin says **rebuild NFL** after inactives → Claude re-runs and drops inactive players. Do not replace that set with the 9 AM empty WO NFL Standard output.

CFB **0 board on Sunday** = no Sunday games (expected).

## Cadence (WO master)

| When | What |
| --- | --- |
| Preview (night before) | Fetch tomorrow’s boards; build tickets tagged `PREVIEW` under `outputs/<slate>/` (incl. Demon books) |
| **9:00 AM ET** | Refresh logs; re-fetch boards; rebuild Std/Gob/Demon lists+tickets; freeze NFL; write `TICKETS_<slate>.md` — **NFL Standard = Claude file if present** |
| **~11:30 AM ET** | Kevin: “rebuild NFL” → Claude hand rebuild after inactives |
| **12:00 PM ET** | Re-run tip filter + ticket build |
| **4:00 PM ET** | Re-run tip filter + ticket build |

Entry script: `scripts/run_daily_wo.ps1`.

## Standing

No circular board←log patch audits. Flags are not drops. Do not change list/ticket rules without Kevin.
