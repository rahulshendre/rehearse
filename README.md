# rehearse

Try a cluster upgrade, a dead machine or a lost zone on copies of your Kubernetes cluster, and see which services go down. Then try your fix against the same event.

`rehearse` is a working name, and this is an early version.

## How it works

1. It reads your cluster with list calls. It never reads Secrets or ConfigMaps, and it drops environment variables, commands and annotations before it writes anything to disk.
2. It starts several private copies on your computer. Each copy runs the real Kubernetes API server, scheduler and controllers. The machines and containers are simulated by [KWOK](https://kwok.sigs.k8s.io/).
3. It makes the same event happen in every copy, waits until Kubernetes has nothing left to do, and reports what each service went through.

Kubernetes does not always make the same choice twice, so results say how often something happened, such as "down in 4 of 14".

## Try it

You need Go 1.26 and a Mac with Apple silicon. The first run downloads about 300 MB of Kubernetes programs.

```shell
go build -o rehearse .
./rehearse crash examples/shop.yaml --zones --only c --with examples/shop-fix.yaml --runs 14
```

In the example shop, `payments` has a single Pod, and both Pods of `orders` are tied to zone a. `shop-fix.yaml` gives `payments` a second Pod and removes the tie. This is part of the output for zone c:

```none
lose zone c, 14 copies now and 14 with the change
                             NOW                           WITH examples/shop-fix.yaml
  Deployment shop/orders     fine in 14 of 14              short in 8 of 14, 1/2 left
  Deployment shop/payments   down in 4 of 14, 0/1 left     short in 6 of 14, 1/2 left
  Deployment shop/web        short in 4 of 14, 5/6 left    fine in 14 of 14
```

The change protects `payments`, and `orders` now takes part of the damage. In zone a, 6 copies showed the other side: `orders` went from down in 6 of 6 to short in 3 of 6.

The other two files go further:

- `shop-fix-2.yaml` also spreads the Pods over zones. It often does not roll out at all: `4 Insufficient memory`.
- `shop-fix-3.yaml` adds one machine to make room. In 12 copies, no service went down in any zone. The change still did not roll out in one of them.

## Commands

| Command | What it does |
|---|---|
| `rehearse snapshot <file>` | Reads the cluster of your current context and writes it to `<file>` |
| `rehearse upgrade <file>` | Replaces every machine by a new one, the way [Amazon EKS documents it](https://docs.aws.amazon.com/eks/latest/userguide/managed-node-update-behavior.html) |
| `rehearse drain <file>` | Empties each machine in turn, as `kubectl drain` does |
| `rehearse crash <file>` | Loses each machine in turn, or each zone with `--zones` |

`<file>` is a snapshot, or YAML that you write by hand. Add `--with <changes>` to run the same events again with your changes. Add `--only <name>` to try one machine or one zone, and `--json` to get one line of JSON for each event. Run a command with `--help` to see all flags.

Kubernetes makes some choices by chance. When a Pod with high priority needs room and several Pods could make way for it, the scheduler picks one of them almost at random. The same event can then hurt a different service each time, so one copy is not enough. The default is 20 copies for each event. Use `--runs` to change it.

### Crash after an upgrade

`rehearse crash <file> --zones --after-upgrade` sends every copy through an upgrade before it loses a zone. An upgrade moves all Pods, so a cluster that survives today can have its Pods in worse places afterwards.

### Upgrades that go wrong

`--stall <time>` makes an upgrade hang: the first new machines join, no more follow, and the old ones take no new Pods for that long.

`--reserve-memory <amount>` and `--reserve-cpu <amount>` make each new machine keep more for itself than the old one did.

### Run your own controllers

A copy contains only the controllers of Kubernetes itself. `--alongside "<command>"` starts one more program next to each copy, such as the Descheduler. `KUBECONFIG` leads the program to the copy, not to your cluster. Pass the variable on if your program does not read it. Waiting times in a copy are 20 times shorter, so shorten the intervals of your program as well. `outages/descheduler.sh` is an example.

If the program stops, that copy counts as "no result".

## What the results mean

| Result | Meaning |
|---|---|
| fine | At least one Pod was ready the whole time, and as many Pods are ready as before |
| interrupted | At some moment no Pod was ready, and the service recovered |
| short | The service still has ready Pods, but fewer than before |
| down | No Pod is ready at the end |

A copy that breaks or never comes to rest counts as "no result", never as a pass.

## How well it matches a real cluster

The predictions were compared with a real [kind](https://kind.sigs.k8s.io/) cluster: Kubernetes v1.36.1, six worker machines in three zones. For each event, the tool saved its prediction first. Then the machines were drained with `kubectl drain`, or frozen to act as dead, with the normal waiting times of Kubernetes.

- In 14 of 15 events, at least one copy ended exactly like the real cluster: the same result and the same number of ready Pods for every service.
- In 7 of the 15 events, every copy agreed, and the real cluster did the same each time.
- The one miss was a drain with only 5 copies. That is why the default is 20.

One event used `check/bystander.yaml`, a layout made for this question: can a crash hurt a service that has nothing there? Zone b was lost, and `payments` ran in zone c. After 5 minutes and 44 seconds Kubernetes moved a more important Pod to zone c and pushed `payments` out. All 20 copies had predicted that.

This is one small cluster with two sets of services, and its containers do nothing. To repeat the comparison, create the cluster with rootful Podman, `kind` and `check/kind.yaml`, then run the script:

```shell
python3 check/check.py check/shop.yaml drain:rehearse-worker crash:zone-a
```

## Replays of public outages

[`outages/`](outages/README.md) rebuilds three cluster changes that went wrong at DFDS and at the UK Ministry of Justice in 2024 and 2025. It lists what the copies showed, what they did not show, and which numbers are made up.

## Files that AI models wrote

[`ai/`](ai/README.md) builds 36 clusters from public Kubernetes files by three AI models, then upgrades them and takes zones away. Almost every outage hit an app with a single Pod.

Four outages hit apps with a rule that spreads Pods across machines, so a second test looks at that rule. It turns off the spreading across zones that Kubernetes does by default. When a zone was lost, apps with two Pods and this rule went down in 8% of the tries, and the same apps without any rule in none.

## What it cannot see

- Problems inside your containers, the network, DNS and real memory use.
- Autoscalers, admission webhooks and custom controllers, unless you start them with `--alongside`.
- How long a new machine needs to start. In a copy it is ready at once.
- How long an outage lasts. Waiting times are shortened.
