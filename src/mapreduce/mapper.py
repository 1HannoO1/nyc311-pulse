import sys, csv

COMPLAINT_IDX = 4   # 4 = complaint_type

sys.stdin.reconfigure(encoding="utf-8", errors="replace")
sys.stdout.reconfigure(encoding="utf-8")

for row in csv.reader(sys.stdin):
    if len(row) > COMPLAINT_IDX:
        key = row[COMPLAINT_IDX].strip()
        if key:
            print(f"{key}\t1")