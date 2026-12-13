import pandas as pd, glob, os, sys

src, out = sys.argv[1], sys.argv[2]   
cols = ["unique_key", "created_date", "closed_date",
        "agency", "complaint_type", "borough", "status"]
os.makedirs(out, exist_ok=True)

files = sorted(glob.glob(os.path.join(src, "**", "*.parquet"), recursive=True))
for i, f in enumerate(files, 1):
    df = pd.read_parquet(f, columns=cols)
    df.to_csv(os.path.join(out, f"part_{i:02d}.csv"), index=False, header=False)
    print(f, "->", len(df), "rows")