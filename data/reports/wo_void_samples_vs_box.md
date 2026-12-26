# VOID samples vs box / game log

## NHL
- Graded VOID rate: **49.6%** (245/494)
- Sample summary: `{'ok_void_dnp': 0, 'ok_void_grader_no_data_no_box': 10, 'grader_NO_DATA_despite_box': 0, 'suspect_played': 0, 'no_box_row': 0, 'unknown_pt': 0}`
- Explanation: NHL VOID 50% on recent graded: 10/10 sampled VOIDs have no player-game row that night (scratch / inactive / grader NO_DATA). Not the null-TOI fake-zero bug (that was L5 padding, already fixed).

| Player | Prop | Actual | Slate | Box check | Verdict |
| --- | --- | ---: | --- | --- | --- |
| Wyatt Johnston | shots_on_goal | nan | 2026-10-24 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |
| Jason Robertson | shots_on_goal | nan | 2026-10-24 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |
| Patrick Kane | shots_on_goal | nan | 2026-10-24 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |
| Bryan Rust | shots_on_goal | nan | 2026-10-24 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |
| Travis Konecny | shots_on_goal | nan | 2026-10-24 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |
| Cole Caufield | goals | nan | 2026-10-24 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |
| Martin Necas | goals | nan | 2026-10-24 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |
| Jason Robertson | goals | nan | 2026-10-24 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |
| Nick Suzuki | goals | nan | 2026-10-24 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |
| Wyatt Johnston | goals | nan | 2026-10-24 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |

## TENNIS
- Graded VOID rate: **72.9%** (3735/5120)
- Sample summary: `{'ok_void_dnp': 0, 'ok_void_grader_no_data_no_box': 10, 'grader_NO_DATA_despite_box': 0, 'suspect_played': 0, 'no_box_row': 0, 'unknown_pt': 0}`
- Explanation: Tennis VOID 73%: sample is mostly missing box attach / NO_DATA on match date (retirements/walkovers and unattached Sackmann rows). Not fake counting zeros.

| Player | Prop | Actual | Slate | Box check | Verdict |
| --- | --- | ---: | --- | --- | --- |
| Juncheng Shang | Total Sets | nan | 2026-10-20 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |
| Dalibor Svrcina | Total Games | nan | 2026-10-20 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |
| Dalibor Svrcina | Total Sets | nan | 2026-10-20 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |
| Kamil Majchrzak | Total Games | nan | 2026-10-20 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |
| Jiri Lehecka | Total Sets | nan | 2026-10-20 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |
| Frances Tiafoe | Total Games | nan | 2026-10-20 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |
| Tomas Martin Etcheverry | Total Games | nan | 2026-10-20 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |
| Yibing Wu | Total Games | nan | 2026-10-20 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |
| Dino Prizmic | Total Sets | nan | 2026-10-20 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |
| Jaime Faria | Total Games | nan | 2026-10-20 | NO_ROW_THAT_DATE | ok_void_grader_no_data_no_box |

## GOLF
- Graded VOID rate: **100.0%** (77/77)
- Sample summary: `{'ok_void_dnp': 0, 'ok_void_grader_no_data_no_box': 0, 'grader_NO_DATA_despite_box': 10, 'suspect_played': 0, 'no_box_row': 0, 'unknown_pt': 0}`
- Explanation: Golf VOID 100%: graded file has actual=NaN reason=NO_DATA on every sampled leg. Round cache has rows, but the grader never attached strokes/birdies. This is a missing-actuals VOID, not a DNP-zero VOID.

| Player | Prop | Actual | Slate | Box check | Verdict |
| --- | --- | ---: | --- | --- | --- |
| Tom Kim | Strokes | nan | 2026-08-30 | PLAYED_rounds=1.00 | grader_NO_DATA_void_despite_box_row |
| Alex Fitzpatrick | Strokes | nan | 2026-08-30 | PLAYED_rounds=1.00 | grader_NO_DATA_void_despite_box_row |
| Tommy Fleetwood | Birdies Or Better | nan | 2026-08-30 | PLAYED_rounds=1.00 | grader_NO_DATA_void_despite_box_row |
| Ryan Gerard | Birdies Or Better | nan | 2026-08-30 | PLAYED_rounds=1.00 | grader_NO_DATA_void_despite_box_row |
| Jacob Bridgeman | Strokes | nan | 2026-08-30 | PLAYED_rounds=1.00 | grader_NO_DATA_void_despite_box_row |
| Xander Schauffele | Strokes | nan | 2026-08-30 | PLAYED_rounds=1.00 | grader_NO_DATA_void_despite_box_row |
| Rory McIlroy | Strokes | nan | 2026-08-30 | PLAYED_rounds=1.00 | grader_NO_DATA_void_despite_box_row |
| Gary Woodland | Strokes | nan | 2026-08-30 | PLAYED_rounds=1.00 | grader_NO_DATA_void_despite_box_row |
| Sam Burns | Strokes | nan | 2026-08-30 | PLAYED_rounds=1.00 | grader_NO_DATA_void_despite_box_row |
| Collin Morikawa | Strokes | nan | 2026-08-30 | PLAYED_rounds=1.00 | grader_NO_DATA_void_despite_box_row |
