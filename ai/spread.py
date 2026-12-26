"""Loses a zone under apps that differ only in their spread rule.

    python3 ai/spread.py <output folder> [--tool ./rehearse]
"""
import argparse, json, pathlib

import yaml

from run import base, fill, tool

MACHINE, ZONE = "kubernetes.io/hostname", "topology.kubernetes.io/zone"


def spread(labels, *keys, when="DoNotSchedule"):
    return {"topologySpreadConstraints": [
        {"maxSkew": 1, "topologyKey": k, "whenUnsatisfiable": when, "labelSelector": {"matchLabels": labels}} for k in keys]}


def apart(labels):
    return {"affinity": {"podAntiAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [
        {"topologyKey": MACHINE, "labelSelector": {"matchLabels": labels}}]}}}


RULES = {
    "no rule": lambda labels: {},
    "machines": lambda labels: spread(labels, MACHINE),
    "machines, soft": lambda labels: spread(labels, MACHINE, when="ScheduleAnyway"),
    "machines and zones": lambda labels: spread(labels, MACHINE, ZONE),
    "anti-affinity by machine": apart,
}


def cluster(rule):
    objects = base(12, "2", "8Gi") + [{"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "apps"}}]
    for pods in (2, 3):
        for i in range(20):
            labels = {"app": f"pods-{pods}-{i + 1}"}
            objects.append({"apiVersion": "apps/v1", "kind": "Deployment",
                            "metadata": {"name": labels["app"], "namespace": "apps"},
                            "spec": {"replicas": pods, "selector": {"matchLabels": labels},
                                     "template": {"metadata": {"labels": labels},
                                                  "spec": {"containers": [{"name": "app", "image": "app"}], **rule(labels)}}}})
    return fill(objects, 50)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("out", type=pathlib.Path)
    p.add_argument("--tool", default="./rehearse")
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--parallel", type=int, default=5)
    args = p.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    for name, rule in RULES.items():
        file = args.out / (name.replace(", ", "-").replace(" ", "-") + ".yaml")
        done = file.with_suffix(".json")
        if not done.exists():
            file.write_text(yaml.safe_dump_all(cluster(rule), sort_keys=False))
            done.write_text(json.dumps(tool(args, "crash", file, "--zones", "--runs", args.runs)))
        runs = [r for event in json.loads(done.read_text()) for r in event["runs"]]
        lost = [r for r in runs if r["Unknown"] or r["Stuck"]]
        print(f"{name}, {len(runs) - len(lost)} of {len(runs)} copies with a result")
        for pods in (2, 3):
            seen = [e for r in runs if r not in lost for e in r["Effects"] if f"/pods-{pods}-" in e["Workload"]]
            out = sum(e["Result"] in ("interrupted", "down") for e in seen)
            whole = sum(e["Before"] == pods for e in seen)
            print(f"  {pods} Pods: outage in {out} of {len(seen)} ({out / len(seen):.1%}), "
                  f"short {sum(e['Result'] == 'short' for e in seen)}, complete before {whole}", flush=True)


if __name__ == "__main__":
    main()
