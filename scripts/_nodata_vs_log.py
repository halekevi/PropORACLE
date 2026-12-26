import pandas as pd
from pathlib import Path
# NHL graded NO_DATA sample vs game log for same slate date
g = pd.read_excel(r"H:\PropORACLE\outputs\2026-10-24\graded_nhl_2026-10-24.xlsx")
voids = g[g.result.astype(str).str.upper()=="VOID"].head(5)
print(voids[["player","team","prop_type","line","direction","actual","reason","actual_source"]].to_string())
log = pd.read_parquet(r"H:\PropORACLE\data\game_logs\nhl_player_games.parquet")
# games on 2026-10-24?
print("log on 10-24", (log.game_date=="2026-10-24").sum())
print("log date max", log.game_date.max(), "espn max", log[log.source=="espn_ref"].game_date.max() if "source" in log.columns else None)
# Johnston around that date
from utils.game_log_windows import norm_player
pk = norm_player("Wyatt Johnston")
print(log[log.player_key==pk].sort_values("game_date").tail(8)[["game_date","toi","shots_on_goal","source","team"]])
