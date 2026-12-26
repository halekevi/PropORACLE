import json
d=json.load(open("data/reports/gated_construction_efficiency_latest.json",encoding="utf-8"))
print("note:", (d.get("note") or "")[:400])
print("window", d.get("window"))
for k,v in (d.get("tracks") or {}).items():
    print("==", k, "==")
    for f in ["slips","decided","wins","losses","voids","win_rate","net_per_10","roi_pct","avg_legs"]:
        if f in v: print(f"  {f}: {v[f]}")
eras=d.get("eras") or {}
print("eras top keys", list(eras.keys()) if isinstance(eras,dict) else type(eras))
if isinstance(eras,dict):
    for ek,ev in eras.items():
        print("ERA", ek)
        if isinstance(ev,dict):
            for tk,tv in ev.items():
                if isinstance(tv,dict) and ("win_rate" in tv or "roi_pct" in tv):
                    print(" ", tk, "wr=", tv.get("win_rate"), "roi=", tv.get("roi_pct"), "decided=", tv.get("decided"), "slips=", tv.get("slips"))
                elif isinstance(tv,dict):
                    # nested tracks
                    for tk2,tv2 in tv.items():
                        if isinstance(tv2,dict) and ("win_rate" in tv2 or "roi_pct" in tv2):
                            print(" ", tk, "/", tk2, "wr=", tv2.get("win_rate"), "roi=", tv2.get("roi_pct"), "n=", tv2.get("decided") or tv2.get("slips"))
