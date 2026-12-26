"""Lose a zone of a real kind cluster under apps with and without a spread rule.

    python3 check/spread.py <output folder> [--tool ./rehearse] [--rounds 15]

The prediction of rehearse is saved before the first machine is frozen.
"""

import argparse
import json
import pathlib
import subprocess
import time
from collections import Counter

from check import kubectl_json, ready, sh

NAMESPACE, ZONE = "spread", "topology.kubernetes.io/zone"
RULES = {
    "plain": {},
    "machines": {"topologySpreadConstraints": [
        {"maxSkew": 1, "topologyKey": "kubernetes.io/hostname", "whenUnsatisfiable": "DoNotSchedule"}]},
}


def manifest(apps):
    items = [{"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": NAMESPACE}}]
    for i in range(apps):
        for rule, spec in RULES.items():
            labels = {"app": f"{rule}-{i + 1}"}
            spec = json.loads(json.dumps(spec))
            for c in spec.get("topologySpreadConstraints", []):
                c["labelSelector"] = {"matchLabels": labels}
            box = {"name": "app", "image": "registry.k8s.io/pause:3.10.1",
                   "resources": {"requests": {"cpu": "50m", "memory": "64Mi"}}}
            items.append({"apiVersion": "apps/v1", "kind": "Deployment",
                          "metadata": {"name": labels["app"], "namespace": NAMESPACE},
                          "spec": {"replicas": 2, "selector": {"matchLabels": labels},
                                   "template": {"metadata": {"labels": labels}, "spec": {"containers": [box], **spec}}}})
    return {"apiVersion": "v1", "kind": "List", "items": items}


def pods():
    return kubectl_json("get", "pods", "-n", NAMESPACE)["items"]


def wait(what, longest, done):
    start = time.time()
    while time.time() - start < longest:
        if done():
            return round(time.time() - start)
        time.sleep(2)
    raise RuntimeError(f"gave up waiting for {what}")


def place(file, wanted):
    sh("kubectl", "delete", "namespace", NAMESPACE, "--ignore-not-found", "--wait=true", timeout=180)
    sh("kubectl", "apply", "-f", str(file))
    wait("the apps to start", 180, lambda: sum(map(ready, pods())) == wanted)


def lose(zone, zones):
    """Freeze a zone and return what each app had left once Kubernetes noticed."""
    dead = [n for n, z in zones.items() if z == zone]
    placed = {}
    for p in pods():
        placed.setdefault(p["metadata"]["labels"]["app"], []).append(p["spec"]["nodeName"])
    sh("podman", "pause", *dead)
    try:
        took = wait("Kubernetes to notice", 180, lambda: not any(ready(p) for p in pods() if p["spec"].get("nodeName") in dead))
        left = Counter({app: 0 for app in placed})
        left.update(p["metadata"]["labels"]["app"] for p in pods() if ready(p))
    finally:
        sh("podman", "unpause", *dead)
    sh("kubectl", "wait", "--for=condition=Ready", "nodes", "--all", "--timeout=180s", timeout=200)
    return {"zone": zone, "seconds": took, "placed": placed, "left": dict(left)}


def predict(tool, out):
    sh(tool, "snapshot", str(out / "snapshot.json"))
    r = subprocess.run([tool, "crash", str(out / "snapshot.json"), "--zones", "--runs", "20", "--json"],
                       capture_output=True, text=True)
    lines = [json.loads(l) for l in r.stdout.splitlines() if l.startswith("{")]
    if not lines:
        raise RuntimeError(r.stderr)
    lost = [run["Unknown"] or run["Stuck"] for event in lines for run in event["runs"]]
    if all(lost):
        raise RuntimeError(f"no copy gave a result: {lost[0]}")
    (out / "prediction.json").write_text(json.dumps(lines))


def report(out, zones):
    copies = [r for event in json.loads((out / "prediction.json").read_text()) for r in event["runs"]]
    good = [r for r in copies if not r["Unknown"] and not r["Stuck"]]
    rounds = [json.loads(f.read_text()) for f in sorted(out.glob("round-*.json"))]
    print(f"{len(good)} of {len(copies)} copies with a result, {len(rounds)} real rounds")
    for rule in RULES:
        seen = [e["Result"] in ("interrupted", "down") for r in good for e in r["Effects"] if f"/{rule}-" in e["Workload"]]
        real = [(r["left"][a], len({zones[n] for n in nodes})) for r in rounds for a, nodes in r["placed"].items() if a.startswith(rule + "-")]
        print(f"{rule:9} predicted {sum(seen)} of {len(seen)} ({sum(seen) / len(seen):.1%}), "
              f"real {sum(l == 0 for l, _ in real)} of {len(real)} ({sum(l == 0 for l, _ in real) / max(1, len(real)):.1%}), "
              f"both Pods in one zone {sum(z == 1 for _, z in real)}", flush=True)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("out", type=pathlib.Path)
    p.add_argument("--tool", default="./rehearse")
    p.add_argument("--apps", type=int, default=20)
    p.add_argument("--rounds", type=int, default=15)
    args = p.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    zones = {n["metadata"]["name"]: n["metadata"]["labels"][ZONE] for n in kubectl_json("get", "nodes")["items"]
             if ZONE in n["metadata"]["labels"]}
    names, wanted = sorted(set(zones.values())), args.apps * len(RULES) * 2
    file = args.out / "apps.json"
    file.write_text(json.dumps(manifest(args.apps)))
    if not (args.out / "prediction.json").exists():
        place(file, wanted)
        predict(args.tool, args.out)
    for i in range(args.rounds):
        done = args.out / f"round-{i + 1:02}.json"
        if done.exists():
            continue
        try:
            place(file, wanted)
            done.write_text(json.dumps(lose(names[i % len(names)], zones)))
        except (RuntimeError, subprocess.TimeoutExpired) as e:
            print(f"round {i + 1}: no result: {e}", flush=True)
            continue
        report(args.out, zones)


if __name__ == "__main__":
    main()
