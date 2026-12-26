"""Compare what rehearse predicts with what a real kind cluster does.

For each event: place the services again, take a snapshot, save the prediction,
make the event happen for real, and judge the result from the watch stream.
This file shares no code with rehearse on purpose.
"""

import argparse
import json
import shutil
import subprocess
import threading
import time
from collections import Counter



def sh(*cmd, check=True, timeout=120):
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if check and r.returncode:
        raise RuntimeError(f"{' '.join(cmd)}: {r.stderr.strip()}")
    return r.stdout


def kubectl_json(*args):
    return json.loads(sh("kubectl", *args, "-o", "json"))


def workload(pod):
    """Name a Pod's workload from the app label that every service here has."""
    app = pod["metadata"].get("labels", {}).get("app")
    return f"{pod['metadata']['namespace']}/{app}" if app else None


def ready(pod):
    if pod["metadata"].get("deletionTimestamp"):
        return False
    conditions = pod.get("status", {}).get("conditions", [])
    return any(c["type"] == "Ready" and c["status"] == "True" for c in conditions)


class Watch:
    """Follow the Pods of one namespace and keep the lowest ready count."""

    def __init__(self, namespace):
        self.namespace, self.stopped, self.gaps = namespace, False, []
        self.pods, self.dead, self.lowest = {}, set(), {}
        self.lock, self.changed, self.history = threading.Lock(), time.time(), []
        self.proc = self.start()
        threading.Thread(target=self.read, daemon=True).start()

    def start(self):
        return subprocess.Popen(
            ["kubectl", "get", "pods", "-n", self.namespace, "--watch", "--output-watch-events", "-o", "json"],
            stdout=subprocess.PIPE, text=True)

    def read(self):
        while not self.stopped:
            problem = "the stream ended"
            for line in self.proc.stdout:
                event = json.loads(line)
                if event["type"] == "ERROR":
                    problem = event["object"].get("message", "unknown error")
                    break
                self.take(event)
            if not self.stopped:
                self.restart(problem)

    def take(self, event):
        pod = event["object"]
        with self.lock:
            if event["type"] == "DELETED":
                self.pods.pop(pod["metadata"]["uid"], None)
            else:
                self.pods[pod["metadata"]["uid"]] = pod
            self.changed = time.time()
            self.note()

    def restart(self, problem):
        """Read all Pods again after a broken stream, and remember the gap."""
        self.proc.kill()
        self.gaps.append((round(time.time(), 1), problem))
        while not self.stopped:
            try:
                pods = kubectl_json("get", "pods", "-n", self.namespace)["items"]
                break
            except (RuntimeError, subprocess.TimeoutExpired):
                time.sleep(1)
        else:
            return
        with self.lock:
            self.pods = {p["metadata"]["uid"]: p for p in pods}
            self.note()
        self.proc = self.start()

    def counts(self):
        out = Counter()
        for pod in self.pods.values():
            if ready(pod) and pod["spec"].get("nodeName") not in self.dead:
                out[workload(pod)] += 1
        return out

    def note(self):
        now = self.counts()
        for name in self.lowest:
            if now[name] < self.lowest[name]:
                self.lowest[name] = now[name]
                self.history.append((round(time.time(), 1), name, now[name]))

    def begin(self):
        with self.lock:
            before = self.counts()
            self.lowest = dict(before)
            return dict(before)

    def silence(self, nodes):
        with self.lock:
            self.dead |= set(nodes)
            self.note()

    def stop(self):
        self.stopped = True
        self.proc.kill()

    def finish(self):
        self.stop()
        with self.lock:
            return dict(self.counts()), dict(self.lowest)


def judge(before, lowest, after):
    if after == 0:
        return "down"
    if lowest == 0:
        return "interrupted"
    return "short" if after < before else "fine"


def place(manifest, namespace, wanted):
    sh("kubectl", "delete", "namespace", namespace, "--ignore-not-found", "--wait=true", timeout=180)
    sh("kubectl", "apply", "-f", manifest)
    deadline = time.time() + 120
    while time.time() < deadline:
        pods = kubectl_json("get", "pods", "-n", namespace)["items"]
        if len(pods) == wanted and all(ready(p) for p in pods):
            return {p["metadata"]["name"]: p["spec"]["nodeName"] for p in pods}
        time.sleep(1)
    raise RuntimeError("the services did not start")


def settle(watch, namespace, dead, longest):
    """Wait until the dead machines are given up and nothing moves any more."""
    start = time.time()
    while time.time() - start < longest:
        time.sleep(1)
        with watch.lock:
            pods = list(watch.pods.values())
            quiet = time.time() - watch.changed
        held = [p for p in pods if p["spec"].get("nodeName") in dead and not p["metadata"].get("deletionTimestamp")]
        starting = [p for p in pods if p["spec"].get("nodeName") not in dead | {None} and not ready(p)]
        if not held and not starting and quiet > 20:
            return round(time.time() - start)
    raise RuntimeError("the real cluster never came to rest")


def predict(tool, snapshot, event, target, runs):
    cmd = [tool, event, snapshot, "--only", target.removeprefix("zone-"), "--runs", str(runs), "--json"]
    if target.startswith("zone-"):
        cmd.append("--zones")
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=400)
    if not r.stdout.strip():
        raise RuntimeError(r.stderr)
    return json.loads(r.stdout)["runs"]


def trial(args, event, target, wanted):
    if shutil.disk_usage(args.out).free < 2.5e9:
        raise RuntimeError("less than 2.5 GB of free disk")
    placed = place(args.manifest, args.namespace, wanted)
    snapshot = f"{args.out}/{event}-{target}-{int(time.time())}.json"
    sh(args.tool, "snapshot", snapshot)
    runs = predict(args.tool, snapshot, event, target, args.runs)
    record = {"event": event, "target": target, "placed": placed, "predicted": runs, "snapshot": snapshot}
    if args.other:
        r = subprocess.run([args.other, "-o", "json"], capture_output=True, text=True, timeout=60)
        record["other"] = {"out": r.stdout, "err": r.stderr, "code": r.returncode}
    with open(snapshot.replace(".json", ".prediction.json"), "w") as f:
        json.dump(record, f, indent=1)

    nodes = [n["metadata"]["name"] for n in kubectl_json("get", "nodes")["items"]
             if n["metadata"]["name"] == target
             or "zone-" + n["metadata"].get("labels", {}).get("topology.kubernetes.io/zone", "") == target]
    watch = Watch(args.namespace)
    time.sleep(3)
    before = watch.begin()
    if sum(before.values()) != wanted:
        watch.stop()
        raise RuntimeError(f"the watch sees {sum(before.values())} ready Pods, not {wanted}")
    record["blocked"] = ""
    try:
        if event == "drain":
            r = subprocess.run(["kubectl", "drain", nodes[0], "--ignore-daemonsets", "--delete-emptydir-data", "--force",
                                "--timeout=60s"], capture_output=True, text=True)
            if r.returncode:
                record["blocked"] = r.stderr.strip().splitlines()[-1]
            record["seconds"] = settle(watch, args.namespace, set(), 180)
        else:
            sh("podman", "pause", *nodes)
            watch.silence(nodes)
            record["seconds"] = settle(watch, args.namespace, set(nodes), 900)
        after, lowest = watch.finish()
    finally:
        watch.stop()
        if event == "drain":
            sh("kubectl", "uncordon", nodes[0])
        else:
            sh("podman", "unpause", *nodes)
    record["history"], record["gaps"] = watch.history, watch.gaps
    record["real"] = {n: {"result": judge(before[n], lowest[n], after.get(n, 0)), "ready": after.get(n, 0), "before": before[n]}
                      for n in before}
    sh("kubectl", "wait", "--for=condition=Ready", "nodes", "--all", "--timeout=180s", timeout=200)
    return record


def compare(record):
    """Return one row for each service: real result, predictions, hit or miss."""
    rows = []
    good = [r for r in record["predicted"] if not r["Unknown"] and not r["Stuck"]]
    for name, real in sorted(record["real"].items()):
        seen = Counter()
        for run in good:
            for e in run["Effects"]:
                if e["Workload"].split(" ", 1)[1] == name:
                    seen[f"{e['Result']} {e['Ready']}/{e['Before']}"] += 1
        got = f"{real['result']} {real['ready']}/{real['before']}"
        kinds = Counter()
        for k, n in seen.items():
            kinds[k.split()[0]] += n
        rows.append({"service": name, "real": got, "predicted": dict(seen), "seen": real["result"] in kinds,
                     "usual": bool(kinds) and kinds.most_common(1)[0][0] == real["result"]})
    return rows


def picture(record):
    """Count the copies in which every service ended exactly as it really did."""
    def hurt(rows):
        return sorted(f"{n} {r} {a}/{b}" for n, r, a, b in rows if r != "fine")

    real = hurt((n, v["result"], v["ready"], v["before"]) for n, v in record["real"].items())
    seen = Counter()
    for run in record["predicted"]:
        if run["Unknown"] or run["Stuck"]:
            seen["no result"] += 1
            continue
        rows = [(e["Workload"].split(" ", 1)[1], e["Result"], e["Ready"], e["Before"]) for e in run["Effects"]]
        seen[", ".join(hurt(r for r in rows if r[0] in record["real"])) or "all fine"] += 1
    return ", ".join(real) or "all fine", seen


def main():
    p = argparse.ArgumentParser()
    p.add_argument("manifest")
    p.add_argument("trials", nargs="+", help="for example drain:rehearse-worker or crash:zone-a")
    p.add_argument("--tool", default="./rehearse")
    p.add_argument("--namespace", default="shop")
    p.add_argument("--pods", type=int, default=21)
    p.add_argument("--runs", type=int, default=20)
    p.add_argument("--out", default=".")
    p.add_argument("--other", help="another tool to run on the same cluster just before the event")
    args = p.parse_args()
    for t in args.trials:
        event, target = t.split(":")
        try:
            record = trial(args, event, target, args.pods)
        except Exception as e:  # keep going, one lost trial must not stop the rest
            print(f"{t}: no result: {e}", flush=True)
            continue
        record["rows"] = compare(record)
        whole, seen = picture(record)
        record["picture"] = {"real": whole, "predicted": dict(seen)}
        with open(f"{args.out}/{event}-{target}-{int(time.time())}.result.json", "w") as f:
            json.dump(record, f, indent=1)
        print(f"{t}: at rest after {record['seconds']} s {record['blocked']}", flush=True)
        print("   predicted stuck:", sum(bool(r["Blocked"]) for r in record["predicted"]), "of", len(record["predicted"]))
        print(f"   whole picture: {seen[whole]} of {sum(seen.values())} copies, real: {whole}", flush=True)
        for r in record["rows"]:
            mark = "ok" if r["usual"] else "sometimes" if r["seen"] else "MISS"
            print(f"   {mark:9} {r['service']:18} real {r['real']:18} predicted {r['predicted']}", flush=True)


if __name__ == "__main__":
    main()
