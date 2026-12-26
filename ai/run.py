"""Builds clusters from Kubernetes files that AI models wrote, and crashes them.

    python3 ai/run.py <clone of Arun-thesis> <output folder> [--tool ./rehearse]

It needs PyYAML and kubectl. The files are not part of this repository.
"""
import argparse, collections, concurrent.futures, json, os, pathlib, shlex, subprocess, sys

import yaml

FREE = ["S03", "S04", "S12", "S16", "S19", "S20"]
SEVERAL = ["S01", "S11", "S13", "S17", "S18"]
ONE = ["S05", "S14"]
SCENARIOS = sorted(FREE + SEVERAL + ONE)
MODELS = {"M1": "Llama 3.3 70B", "M2": "DeepSeek Chat", "M3": "Claude Sonnet 5"}
PROMPTS = ["P0", "P1", "P2", "P3"]
SAMPLES = ["r1", "r2", "r3"]
APPS = ("Deployment", "StatefulSet", "Pod")
# Everything that decides how many Pods run and where.
KINDS = APPS + ("PersistentVolumeClaim", "PodDisruptionBudget", "Service")


def base(machines=6, cpu="4", memory="16Gi"):
    out = []
    for i in range(machines):
        name, size = f"node-{i + 1}", {"cpu": cpu, "memory": memory, "pods": "110"}
        labels = {"kubernetes.io/hostname": name, "topology.kubernetes.io/region": "eu",
                  "topology.kubernetes.io/zone": "abc"[i % 3], "disktype": "ssd"}
        out.append({"apiVersion": "v1", "kind": "Node", "metadata": {"name": name, "labels": labels},
                    "status": {"allocatable": size, "capacity": size}})
    out.append({"apiVersion": "storage.k8s.io/v1", "kind": "StorageClass",
                "metadata": {"name": "disk", "annotations": {"storageclass.kubernetes.io/is-default-class": "true"}},
                "provisioner": "kubernetes.io/no-provisioner", "volumeBindingMode": "WaitForFirstConsumer"})
    for zone in "abc":
        for i in range(8):
            term = {"key": "topology.kubernetes.io/zone", "operator": "In", "values": [zone]}
            out.append({"apiVersion": "v1", "kind": "PersistentVolume", "metadata": {"name": f"disk-{zone}-{i}"},
                        "spec": {"capacity": {"storage": "100Gi"}, "accessModes": ["ReadWriteOnce"],
                                 "storageClassName": "disk", "persistentVolumeReclaimPolicy": "Retain",
                                 "local": {"path": "/disk"},
                                 "nodeAffinity": {"required": {"nodeSelectorTerms": [{"matchExpressions": [term]}]}}}})
    for s in SCENARIOS:
        out.append({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": s.lower()}})
    return out


def read(file, scenario):
    """Returns the objects of one file that matter, or None if it is not YAML."""
    try:
        docs = [d for d in yaml.safe_load_all(file.read_text()) if isinstance(d, dict)]
    except yaml.YAMLError:
        return None
    docs = [i for d in docs for i in (d.get("items") or [] if d.get("kind") == "List" else [d])]
    least = {}
    for d in docs:
        if d.get("kind") == "HorizontalPodAutoscaler":
            spec = d.get("spec") or {}
            least[(spec.get("scaleTargetRef") or {}).get("name")] = spec.get("minReplicas") or 1
    docs = [d for d in docs if d.get("kind") in KINDS]
    for d in docs:
        d.setdefault("metadata", {})["namespace"] = scenario.lower()
        spec = d.get("spec") or {}
        claims = [d] if d["kind"] == "PersistentVolumeClaim" else spec.get("volumeClaimTemplates") or []
        for claim in claims:
            claim.setdefault("spec", {})["storageClassName"] = "disk"
        if d["kind"] in ("Deployment", "StatefulSet") and d["metadata"].get("name") in least:
            spec["replicas"] = max(spec.get("replicas") or 1, least[d["metadata"]["name"]])
    return docs


UNITS = {"Ki": 2**-10, "Mi": 1, "Gi": 2**10, "K": 1e3 / 2**20, "M": 1e6 / 2**20, "G": 1e9 / 2**20}


def mebibytes(quantity):
    number = str(quantity).rstrip("KMGi")
    return float(number) * UNITS.get(str(quantity)[len(number):], 2**-20)


def fill(objects, percent):
    """Gives every container a memory request and adds services of other teams
    until the machines are this full."""
    room = sum(mebibytes(o["status"]["allocatable"]["memory"]) for o in objects if o["kind"] == "Node")
    used = 0
    for o in objects:
        if o["kind"] not in APPS:
            continue
        alone = o["kind"] == "Pod"
        pod = o["spec"] if alone else o["spec"]["template"]["spec"]
        for c in pod["containers"]:
            c["resources"] = c.get("resources") or {}
            limits, asked = c["resources"].get("limits") or {}, c["resources"].get("requests") or {}
            c["resources"]["requests"] = {"cpu": "100m", "memory": "256Mi", **limits, **asked}
            used += mebibytes(c["resources"]["requests"]["memory"]) * (1 if alone else o["spec"].get("replicas", 1))
    objects.append({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "other-teams"}})
    for i in range(round((room * percent / 100 - used) / (3 * 1024))):
        labels = {"app": f"service-{i + 1}"}
        container = {"name": "app", "image": "app", "resources": {"requests": {"cpu": "100m", "memory": "1Gi"}}}
        objects.append({"apiVersion": "apps/v1", "kind": "Deployment",
                        "metadata": {"name": labels["app"], "namespace": "other-teams"},
                        "spec": {"replicas": 3, "selector": {"matchLabels": labels},
                                 "template": {"metadata": {"labels": labels}, "spec": {"containers": [container]}}}})
    return objects


def check(folder, answers):
    """Runs next to a copy and asks its API server about every file."""
    def ask(file):
        r = subprocess.run(["kubectl", "--kubeconfig", os.environ["KUBECONFIG"], "create", "--dry-run=server",
                            "-o", "name", "-f", str(file)], capture_output=True, text=True)
        return file.stem, r.returncode == 0, r.stderr.strip()
    with concurrent.futures.ThreadPoolExecutor(6) as pool:
        result = {n: "" if ok else err for n, ok, err in pool.map(ask, sorted(pathlib.Path(folder).glob("*.yaml")))}
    temp = pathlib.Path(answers + ".part")
    temp.write_text(json.dumps(result, indent=1))
    temp.rename(answers)


def tool(args, *rest):
    r = subprocess.run([args.tool, *map(str, rest), "--json", "--parallel", str(args.parallel)],
                       capture_output=True, text=True)
    lines = [json.loads(l) for l in r.stdout.splitlines() if l.startswith("{")]
    if not lines:
        sys.exit(f"no answer from {rest}: {r.stderr[-800:]}")
    return lines


def main():
    if sys.argv[1:2] == ["check"]:
        return check(*sys.argv[2:])
    p = argparse.ArgumentParser()
    p.add_argument("clone", type=pathlib.Path)
    p.add_argument("out", type=pathlib.Path)
    p.add_argument("--tool", default="./rehearse")
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--parallel", type=int, default=5)
    p.add_argument("--only", default="", help="only clusters whose name contains this")
    p.add_argument("--after-upgrade", action="store_true", help="upgrade every copy, then lose a zone")
    p.add_argument("--full", type=int, default=0, help="fill 12 smaller machines to this percentage")
    args = p.parse_args()
    files, clusters = args.out / "files", args.out / "clusters"
    files.mkdir(parents=True, exist_ok=True)
    clusters.mkdir(exist_ok=True)

    unreadable, empty = [], []
    for s in SCENARIOS:
        for m in MODELS:
            for q in PROMPTS:
                for r in SAMPLES:
                    name = f"{s}_{q}_{m}_{r}"
                    source = args.clone / "runs" / name / "manifest.yaml"
                    docs = read(source, s) if source.exists() else None
                    if docs is None:
                        unreadable.append(name)
                    elif not any(d["kind"] in APPS for d in docs):
                        empty.append(name)
                    else:
                        (files / f"{name}.yaml").write_text(yaml.safe_dump_all(docs, sort_keys=False))
    answers = args.out / "check.json"
    if not answers.exists():
        (args.out / "base.yaml").write_text(yaml.safe_dump_all(base(), sort_keys=False))
        me = f"{shlex.quote(sys.executable)} {pathlib.Path(__file__).resolve()} check {files.resolve()} {answers.resolve()}"
        # A stalled upgrade keeps the copy alive while the files are checked.
        tool(args, "upgrade", args.out / "base.yaml", "--runs", 1, "--extra", 1, "--stall", "40m", "--alongside", me)
    refused = {n: why for n, why in json.loads(answers.read_text()).items() if why}
    print(f"{len(unreadable)} files missing or not YAML, {len(empty)} without an app, {len(refused)} refused by the API server")

    for m in MODELS:
        for q in PROMPTS:
            for r in SAMPLES:
                name = f"{m}_{q}_{r}" + (f"-full{args.full}" if args.full else "")
                done = clusters / (f"{name}-after.json" if args.after_upgrade else f"{name}.json")
                if args.only not in name or done.exists():
                    continue
                objects = base(12, "2", "8Gi") if args.full else base()
                for s in SCENARIOS:
                    f = files / f"{s}_{q}_{m}_{r}.yaml"
                    if f.exists() and f.stem not in refused:
                        objects += list(yaml.safe_load_all(f.read_text()))
                if args.full:
                    objects = fill(objects, args.full)
                file = clusters / f"{name}.yaml"
                file.write_text(yaml.safe_dump_all(objects, sort_keys=False))
                if args.after_upgrade:
                    lines = tool(args, "crash", file, "--zones", "--after-upgrade", "--runs", args.runs)
                else:
                    lines = tool(args, "crash", file, "--zones", "--runs", args.runs)
                    if not args.full:
                        lines += tool(args, "upgrade", file, "--runs", args.runs)
                done.write_text(json.dumps(lines))
                print(name, "done", flush=True)


if __name__ == "__main__":
    main()
