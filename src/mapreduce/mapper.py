"""
mapper.py - Hadoop Streaming mapper (NYC 311 Pulse, Task 4)

Task:   count 311 service requests per complaint_type.
Input:  CSV lines on stdin, no header, 7 columns:
        0 unique_key, 1 created_date, 2 closed_date, 3 agency,
        4 complaint_type, 5 borough, 6 status
Output: "<complaint_type>\t1" for every record on stdout.
        Records with an empty complaint_type are skipped.
"""
import sys, csv

COMPLAINT_IDX = 4   # 4 = complaint_type

sys.stdin.reconfigure(encoding="utf-8", errors="replace")
sys.stdout.reconfigure(encoding="utf-8")

for row in csv.reader(sys.stdin):
    if len(row) > COMPLAINT_IDX:
        key = row[COMPLAINT_IDX].strip()
        if key:
            print(f"{key}\t1")