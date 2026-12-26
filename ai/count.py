"""Counts what ai/run.py measured: python3 ai/count.py <output folder>"""
import collections, json, pathlib, re, sys

import yaml

from run import FREE, MODELS, ONE, PROMPTS, SEVERAL

out = pathlib.Path(sys.argv[1])
OUTAGE = ("interrupted", "down")
DATABASE = re.compile("db|database|postgres|mysql|mariadb|mongo|redis", re.I)


def apps(file):
    """What each app of a cluster asked for."""
    found = {}
    for d in yaml.safe_load_all(file.read_text()):
        if d["kind"] not in ("Deployment", "StatefulSet", "Pod"):
            continue
        spec = d.get("spec") or {}
        pod = spec if d["kind"] == "Pod" else (spec.get("template") or {}).get("spec") or {}
        rules = pod.get("topologySpreadConstraints") or (pod.get("affinity") or {}).get("podAntiAffinity")
        wanted = 1 if d["kind"] == "Pod" else spec.get("replicas", 1)
        words = [d["metadata"]["name"]] + [c.get("image") or "" for c in pod.get("containers") or []]
        database = any(DATABASE.search(w) for w in words)
        found[f"{d['kind']} {d['metadata']['namespace']}/{d['metadata']['name']}"] = (wanted, bool(rules), database)
    return found


rows, unknown, blocked, silent, gone = [], 0, collections.Counter(), set(), set()
for file in sorted((out / "clusters").glob("*.json")):
    name, _, level = file.stem.removesuffix("-after").partition("-full")
    model, prompt, sample = name.split("_")
    asked = apps(file.with_name(file.stem.removesuffix("-after") + ".yaml"))
    for line in json.loads(file.read_text()):
        event = "upgrade" if line["event"] == "upgrade" else "zone after an upgrade" if "after" in line["event"] else "zone"
        if level:
            event += f", {level}% full"
        for run in line["runs"]:
            if run["Unknown"] or run["Stuck"]:
                unknown += 1
                continue
            blocked[event] += bool(run["Blocked"])
            seen = {e["Workload"]: e for e in run["Effects"]}
            for app, (wanted, rules, database) in asked.items():
                e = seen.get(app)
                if not e or not e["Before"]:
                    if not level:
                        (gone if "after" in event else silent).add((name, app))
                    continue
                scenario = app.split()[1].split("/")[0].upper()
                group = "filler" if scenario == "OTHER-TEAMS" else "free" if scenario in FREE else "one" if scenario in ONE else "several"
                rows.append(dict(event=event, model=model, prompt=prompt, group=group, scenario=scenario, wanted=wanted, database=database,
                                 rules=rules, app=(name, app), out=e["Result"] in OUTAGE, result=e["Result"], short=e["Result"] == "short"))


def share(rows):
    return f"{sum(r['out'] for r in rows)} of {len(rows)} ({sum(r['out'] for r in rows) / len(rows):.0%})" if rows else "none"


plain = [r for r in rows if "full" not in r["event"]]
print(f"{len({r['app'][0] for r in plain})} clusters, {len({r['app'] for r in plain})} apps, "
      f"{unknown} copies without a result, {len(silent)} apps that never started, blocked: {dict(blocked)}")
for event in ("zone", "upgrade", "zone after an upgrade"):
    now = [r for r in rows if r["event"] == event]
    if not now:
        continue
    print(f"\n{event}: outage in {share(now)}")
    print("  one Pod            ", share([r for r in now if r["wanted"] == 1]))
    print("  several, no rule   ", share([r for r in now if r["wanted"] > 1 and not r["rules"]]))
    print("  several, with rule ", share([r for r in now if r["wanted"] > 1 and r["rules"]]))
    for g in ("free", "several", "one"):
        print(f"  task group {g:8}", share([r for r in now if r["group"] == g]))
    for m, name in MODELS.items():
        print(f"  {name:16}", share([r for r in now if r["model"] == m]), "| free tasks only:",
              share([r for r in now if r["model"] == m and r["group"] == "free"]))
    for p in PROMPTS:
        print(f"  prompt style {p}  ", share([r for r in now if r["prompt"] == p and r["group"] == "free"]), "(free tasks)")

free = {r["app"]: r for r in rows if r["group"] == "free" and "full" not in r["event"]}.values()


def single(apps):
    apps = list(apps)
    return f"{sum(a['wanted'] == 1 for a in apps)} of {len(apps)} ({sum(a['wanted'] == 1 for a in apps) / len(apps):.0%})"


for event in sorted({r["event"] for r in rows if "full" in r["event"]}):
    now = [r for r in rows if r["event"] == event]
    print(f"\n{event}, {len({r['app'][0] for r in now})} clusters")
    for title, some in (("one Pod", [r for r in now if r["wanted"] == 1]),
                        ("several, no rule", [r for r in now if r["wanted"] > 1 and not r["rules"] and r["group"] != "filler"]),
                        ("several, with rule", [r for r in now if r["wanted"] > 1 and r["rules"]]),
                        ("other teams", [r for r in now if r["group"] == "filler"])):
        if some:
            print(f"  {title:19} outage {share(some)}, short of Pods {sum(r['short'] for r in some)}")

print("\nApps with one Pod when the task did not give a number, databases left out:")
for m, name in MODELS.items():
    mine = [a for a in free if a["model"] == m and not a["database"]]
    print(f"  {name:16}", single(mine), "| prompt without an example:", single(a for a in mine if a["prompt"] == "P0"),
          "| with one:", single(a for a in mine if a["prompt"] != "P0"))
for p in PROMPTS:
    print(f"  prompt style {p} ", single(a for a in free if a["prompt"] == p and not a["database"]))
print("  all              ", single(a for a in free if not a["database"]))
print("  databases        ", single(a for a in free if a["database"]))
bad = collections.Counter()
for r in rows:
    if r["out"] and r["wanted"] > 1:
        bad[(r["event"], r["scenario"], r["wanted"], r["result"])] += 1
print("\nApps with several Pods and an outage:", bad.most_common(20))
if gone:
    print("Without a ready Pod after the upgrade, so not in the last part:", collections.Counter(n.split()[0] for _, n in gone))
if silent:
    print("Never started:", collections.Counter(n.split()[1].split("/")[0] for _, n in silent))
