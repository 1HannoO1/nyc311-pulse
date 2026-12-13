"""
reducer.py - Hadoop Streaming reducer and combiner (NYC 311 Pulse, Task 4)

Input:  "<key>\t<count>" lines on stdin, sorted by key (done by Hadoop).
Output: "<key>\t<total count>" once per key.
The same script is used as the combiner, because summing is associative.
"""


import sys

sys.stdin.reconfigure(encoding="utf-8", errors="replace")
sys.stdout.reconfigure(encoding="utf-8")

current, total = None, 0
for line in sys.stdin:
    line = line.rstrip("\n")
    if "\t" not in line:
        continue
    key, val = line.rsplit("\t", 1)
    if key == current:
        total += int(val)
    else:
        if current is not None:
            print(f"{current}\t{total}")
        current, total = key, int(val)
if current is not None:
    print(f"{current}\t{total}")