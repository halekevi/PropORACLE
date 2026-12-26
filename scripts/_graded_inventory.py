from pathlib import Path
import pandas as pd
from collections import Counter

OUT = Path(r"H:\PropORACLE\outputs")
TEMP = Path(r"H:\PropORACLE\ui_runner\templates")
GS = Path(r"H:\PropORACLE\ui_runner\graded_slate")

print("=== graded_*.xlsx under outputs (recent) ===")
files = sorted(OUT.rglob("graded_*.xlsx"), key=lambda p: p.stat().st_mtime, reverse=True)[:40]
for f in files:
    print(f"{f.relative_to(OUT)}  size={f.stat().st_size}  mtime={pd.Timestamp(f.stat().st_mtime, unit='s')}")

print("\n=== graded_props_*.json templates (recent) ===")
jfiles = sorted(TEMP.glob("graded_props_*.json"), key=lambda p: p.stat().st_mtime, reverse=True)[:15]
for f in jfiles:
    print(f.name, f.stat().st_size, pd.Timestamp(f.stat().st_mtime, unit='s'))

print("\n=== graded_slate folders ===")
if GS.exists():
    for d in sorted(GS.iterdir(), reverse=True)[:12]:
        xs = list(d.glob("graded_*.xlsx"))
        print(d.name, "xlsx", len(xs), [x.name for x in xs[:6]])

# Per-sport counts of graded files + VOID/NO_DATA
print("\n=== per-sport graded inventory ===")
for sport in ["nhl","nfl","tennis","soccer","golf","mlb","cbb","nba","cfb"]:
    xs = sorted(OUT.rglob(f"graded_{sport}_*.xlsx"), key=lambda p: p.stat().st_mtime, reverse=True)
    print(f"\n{sport.upper()}: {len(xs)} files")
    for f in xs[:5]:
        try:
            df = pd.read_excel(f)
        except Exception as e:
            print(" ", f.name, "READ_FAIL", e)
            continue
        col = next((c for c in ("result","leg_result","grade") if c in df.columns), None)
        reason = df["reason"].astype(str).value_counts().head(5).to_dict() if "reason" in df.columns else {}
        actual_na = int(df["actual"].isna().sum()) if "actual" in df.columns else (int(df["actual_value"].isna().sum()) if "actual_value" in df.columns else None)
        vc = df[col].astype(str).str.upper().value_counts().to_dict() if col else {}
        print(f"  {f.parent.name}/{f.name} rows={len(df)} results={vc} actual_na={actual_na} reasons={reason}")
