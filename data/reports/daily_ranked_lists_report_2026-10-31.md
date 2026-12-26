# Daily ranked lists report — 2026-10-31 (REBUILT Standards)

- Now ET: `2026-10-31T14:11:46.172932-04:00`
- NBA Standard Model: `calibrated logistic (nba_standard_logistic.pkl): base_rate(category×side), k5, k10, line-vs-avg gap, z-score, minutes flags` · AUC test **0.5359**
- CFB Score formula: `0.35*L10_hr + 0.30*(L5/5) + 0.20*cushion + 0.15*matchup` · distinct scores on 5/5: [0.752, 0.771, 0.78, 0.791, 0.815, 0.884, 0.917, 0.947]

## missing_hit_counts
missing_hit_counts = board rows where line_hits_over_5 / under_5 / over_10 / under_10 are NaN (no attached L5/L10 on the step file). For CFB we now recompute from stat_g1..g10 instead; rows with no contiguous g-values are dropped as thin_no_stat_g (e.g. Atkinson ORST — all NaN). Previously those NaN board counts were counted here.
- CFB Standard board-NaN tally: **88**
- CFB Goblin board-NaN tally: **212**
- Actual CFB drops for no g-values: thin_no_stat_g_lt5 = 88 (Standard) / 212 (Goblin)

## CFB L5/L10 from stat_g1..g10
- Mismatches vs board hit counts: **0** (see `cfb_stat_g_vs_board_mismatches_2026-10-31.json`)
- Bo Jackson Rush Yds 89.5: [{'side': 'UNDER', 'l10': '9/10', 'l5': '5/5', 'score': 0.9166, 'list': 'pool'}, {'side': 'UNDER', 'l10': '9/10', 'l5': '5/5', 'score': 0.9166, 'list': 'pool'}, {'side': 'UNDER', 'l10': '9/10', 'l5': '5/5', 'score': 0.9166, 'list': 'pool'}]
- Rappleyea Rec Yds 38.5: [{'side': 'UNDER', 'l10': '9/10', 'l5': '5/5', 'score': 0.7908, 'list': 'pool'}, {'side': 'UNDER', 'l10': '9/10', 'l5': '5/5', 'score': 0.7908, 'list': 'pool'}, {'side': 'UNDER', 'l10': '9/10', 'l5': '5/5', 'score': 0.7908, 'list': 'pool'}]
- Atkinson drops: ['thin_no_stat_g n=0 prop=Pass+Rush Yds line=315.5', 'thin_no_stat_g n=0 prop=Pass Yards line=312.5', 'thin_no_stat_g n=0 prop=Pass Attempts line=35.0', 'thin_no_stat_g n=0 prop=Pass Completions line=23.5', 'thin_no_stat_g n=0 prop=Rush Attempts line=4.5', 'thin_no_stat_g n=0 prop=Rush Yards line=3.5']
- Wisner drops: ['thin_l10_lt7 n=5 prop=Rush+Rec Yds line=93.5 vals=[119.0, 39.0, 106.0, 53.0, 38.0]', 'thin_l10_lt7 n=5 prop=Rush Yards line=67.5 vals=[63.0, 20.0, 46.0, 41.0, 34.0]', 'thin_l10_lt7 n=5 prop=Receiving Yards line=18.5 vals=[56.0, 19.0, 60.0, 12.0, 4.0]', 'thin_no_stat_g n=0 prop=Rush Attempts line=15.5', 'thin_l10_lt7 n=5 prop=Rush Yards line=60.5 vals=[63.0, 20.0, 46.0, 41.0, 34.0]', 'thin_l10_lt7 n=5 prop=Rush Yards line=49.5 vals=[63.0, 20.0, 46.0, 41.0, 34.0]', 'thin_l10_lt7 n=5 prop=Rush Yards line=39.5 vals=[63.0, 20.0, 46.0, 41.0, 34.0]', 'thin_l10_lt7 n=5 prop=Receiving Yards line=14.5 vals=[56.0, 19.0, 60.0, 12.0, 4.0]']

## Counts
- NBA Standard 5/5 **16** · 4/5+ **47**
- CFB Standard 5/5 **9** · 4/5+ **24**
- NBA Goblin 5/5 uncapped **100** → capped **14** (2/game, 1/player)
- CFB Goblin 5/5 uncapped **37** → capped **25**

## NBA Standard Model samples (should differ from old 0.415 board confidence)
- Scoot Henderson UNDER Assists 3.5 Model=0.6544
- Scoot Henderson UNDER Rebs+Asts 6.5 Model=0.619
- Scoot Henderson UNDER Free Throws Attempted 2.5 Model=0.5473
- Zach LaVine OVER Free Throws Attempted 4.5 Model=0.5161
- Donovan Clingan UNDER Rebounds 11.5 Model=0.5726
- Donovan Clingan UNDER Pts+Rebs 23.5 Model=0.5359
- Donovan Clingan UNDER Pts+Rebs+Asts 25.5 Model=0.5322

## Goblin history
- Discover pooled: {'hits': 1907, 'n': 2611, 'rate': 0.7304, 'wilson': (0.713, 0.747)}
- Night bootstrap: {'gate': 'NBA Goblin OVER L10>=8 (graded_props night bootstrap)', 'pooled_hits': 4625, 'pooled_n': 6456, 'pooled_rate': 0.7163878562577447, 'nights': 28, 'boot_95': (0.6921626899967573, 0.7412481863119978), 'note': 'Pooled Wilson understates uncertainty; night bootstrap resamples nights. Even the boot low end is only a few points above ~68% Goblin break-even.'}

## Tickets
Not started — Claude reviews first.
