import json
from pathlib import Path
# 71/127 book if present
for p in [
 "data/reports/gated_goblin_slip_manifest_20261007.json",
 "data/reports/gated_construction_efficiency.json",
]:
  path=Path(p)
  if not path.exists():
    print("missing", p); continue
  d=json.load(open(path,encoding="utf-8"))
  if "manifest" in str(path):
    slips=d.get("slips") or d.get("rows") or d
    if isinstance(slips, list):
      decided=[s for s in slips if str(s.get("result") or s.get("grade") or "").upper() in ("WIN","LOSS","HIT","MISS","W","L") or s.get("decided")]
      wins=[s for s in slips if str(s.get("result") or s.get("grade") or "").upper() in ("WIN","HIT","W") or s.get("won") is True]
      print(p, "n=", len(slips), "keys0", list(slips[0].keys())[:20] if slips and isinstance(slips[0],dict) else type(slips))
      # try common fields
      wr = d.get("win_rate") or d.get("record") or d.get("summary")
      print(" top keys", list(d.keys())[:30] if isinstance(d,dict) else None, "summary", wr)
    elif isinstance(d,dict):
      print(p, "keys", list(d.keys())[:40])
      for k in ["record","wins","losses","n","decided","win_rate","note","summary"]:
        if k in d: print(" ",k,d[k])
  else:
    print(p, "tracks", list((d.get("tracks") or {}).keys()))
