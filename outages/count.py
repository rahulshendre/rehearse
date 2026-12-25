"""Counts one replay: rehearse upgrade <file> --json > result.json; python3 outages/count.py result.json"""
import collections
import json
import sys

for file in sys.argv[1:]:
    for line in open(file):
        event = json.loads(line)
        runs = [r for r in event["runs"] if not r["Unknown"] and not r["Stuck"]]
        print(f"{file}, {event['event']}: {len(runs)} of {len(event['runs'])} copies gave a result")
        results = collections.defaultdict(collections.Counter)
        for run in runs:
            for e in run["Effects"]:
                name = e["Workload"].split("/")[1]
                if not name.startswith("team-"):
                    results[name][e["Result"]] += 1
        for name, seen in results.items():
            print(f"  {name}: " + ", ".join(f"{what} in {n}" for what, n in seen.most_common()))
        three = [[e for e in r["Effects"] if e["Before"] == 3] for r in runs]
        lost = [sum(e["Result"] in ("interrupted", "down") for e in t) for t in three]
        if lost and len(three[0]) > 1:
            print(f"  services with three Pods that lost all of them: {min(lost)} to {max(lost)} of {len(three[0])}")
