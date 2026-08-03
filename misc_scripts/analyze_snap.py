import argparse, tracemalloc, linecache, textwrap, sys

parser = argparse.ArgumentParser(description="Pretty-print a tracemalloc snapshot")
parser.add_argument("snapfile", help="*.tracemalloc file to open")
parser.add_argument("-n", "--limit", type=int, default=20,
                    help="how many rows to show (default 20)")
parser.add_argument("-k", "--key", choices=["lineno","filename","traceback"],
                    default="lineno", help="grouping key (default lineno)")
args = parser.parse_args()

snap = tracemalloc.Snapshot.load(args.snapfile)    # ← real work  :contentReference[oaicite:0]{index=0}
stats = snap.statistics(args.key)

print(f"\nTop {args.limit} by {args.key} in {args.snapfile}\n" + "-"*60)
for i, stat in enumerate(stats[:args.limit], 1):
    frame = stat.traceback[0]
    line  = linecache.getline(frame.filename, frame.lineno).strip()
    size  = stat.size / 1024
    print(f"#{i:02}  {frame.filename}:{frame.lineno:>4}  {size:10.1f} KiB  "
          f"{stat.count:7} blocks")
    if line:
        print("     ›", textwrap.shorten(line, 120))
print("-"*60)
total = sum(s.size for s in stats)
print(f"Total traced size: {total/1024:,.1f} KiB")

