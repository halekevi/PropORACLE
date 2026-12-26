import json
d=json.load(open("data/reports/gated_goblin_slip_manifest_20261007.json",encoding="utf-8"))
slips=d["slips"]
resolved=[s for s in slips if s.get("resolved")]
wins=[s for s in resolved if s.get("win")]
losses=[s for s in resolved if s.get("win") is False]
print("n", d.get("n"), "resolved", d.get("resolved"), "unresolved", d.get("unresolved"))
print("wins", len(wins), "losses", len(losses), "wr", round(len(wins)/max(len(resolved),1),4))
# by sports / group
from collections import Counter
print("groups", Counter(s.get("group") for s in resolved).most_common(10))
print("win by group")
for g,n in Counter(s.get("group") for s in resolved).most_common(10):
  w=sum(1 for s in resolved if s.get("group")==g and s.get("win"))
  print(f"  {g}: {w}/{n} = {w/n:.1%}")
