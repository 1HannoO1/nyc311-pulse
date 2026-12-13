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