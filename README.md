# rehearse

`rehearse` is a crash test for Kubernetes clusters. It makes copies of your cluster on your computer, then upgrades them, stops machines or takes a zone away, and shows which services go down. You can run the same test again with a fix.

![Four steps. 1: production is copied to a laptop, as 20 copies. 2: a zone fails in the copies, and orders and payments go down there. 3: the same zone fails in 20 copies with a fix, and both stay up. 4: the fix is applied to production. Users reach production in every step.](docs/images/how-it-works.png)

Think of a car crash test. The lab builds neither the car nor the dummies. It sets up the crash and measures who gets hurt. Here the car is Kubernetes, the dummies are simulated machines from [KWOK](https://kwok.sigs.k8s.io/), and `rehearse` is the lab.

It only reads your cluster and never changes it, so the last step is yours. The services in the picture are made up. The numbers on this page come from real runs.

## Example: a spread rule that causes outages

A common rule tells Kubernetes to put the Pods of an app on different machines. In this test, apps with that rule went down more often than apps without any rule:

![When a zone is lost, 0 of 300 apps without a spread rule go down. With a rule that spreads by machine, 23 of 300 go down, because both Pods are in the lost zone. With a rule that spreads by machine and zone, 0 of 300 go down.](docs/images/spread-rule.png)

Each dot is one app with two Pods, in one copy that lost a zone. Kubernetes spreads Pods across zones by default, but [only if the Pod has no spread rule of its own](https://kubernetes.io/docs/concepts/scheduling-eviction/topology-spread-constraints/#cluster-level-default-constraints). With a rule for machines alone, both Pods can end up in one zone.

A real test cluster gave the same picture: 16 of 300 apps with the rule went down, and 0 of 300 without it. See [the numbers from the copies](ai/README.md#a-spread-rule-that-makes-an-app-less-safe) and [from the real cluster](check/README.md#a-rule-that-makes-an-app-less-safe).

This command lists the apps in your cluster that have such a rule and no rule for zones:

```shell
kubectl get deployments,statefulsets -A -o json | jq -r '.items[]
  | select(.spec.template.spec.topologySpreadConstraints // []
      | length > 0 and all(.[]; .topologyKey != "topology.kubernetes.io/zone"))
  | "\(.kind) \(.metadata.namespace)/\(.metadata.name)"'
```

## Try it

You need Go 1.26, and macOS with Apple silicon or Linux. The first run downloads about 300 MB of Kubernetes programs.

```shell
git clone https://github.com/rahulshendre/rehearse
cd rehearse
go build -o rehearse .
./rehearse crash examples/shop.yaml --zones --only c --with examples/shop-fix-2.yaml
```

```
lose zone c, 20 copies now and 20 with the change
 now:
  before the event Deployment shop/orders has 1 of 2 Pods (1 of 20)
  afterwards all Pods of Deployment shop/fraud-check share one machine (2 of 20)
 with examples/shop-fix-2.yaml:
  before the event Deployment shop/orders has 1 of 2 Pods (1 of 20)
                             NOW                           WITH examples/shop-fix-2.yaml
  Deployment shop/checkout   short in 14 of 20, 2/3 left   fine in 20 of 20
  Deployment shop/orders     short in 1 of 20, 1/2 left    fine in 20 of 20
  Deployment shop/payments   down in 8 of 20, 0/1 left     fine in 20 of 20
  Deployment shop/reports    short in 16 of 20, 3/4 left   short in 1 of 20, 3/4 left
  Deployment shop/web        short in 7 of 20, 5/6 left    fine in 20 of 20
  StatefulSet shop/search    short in 20 of 20, 2/3 left   short in 20 of 20, 2/3 left
```

The example is a small shop on six machines. `payments` has a single Pod, so it goes down when that Pod is in zone c. The fix adds a second Pod with a higher priority, spreads the two by machine and by zone, and adds a machine to the cluster. `search` is a StatefulSet, and Kubernetes [does not replace its Pods](https://kubernetes.io/docs/tasks/run-application/force-delete-stateful-set-pod/) while it cannot reach their machine. That is why it stays short.

Your numbers will differ, because each copy makes its own random choices. In four other runs of 20 copies without the fix, `payments` had no ready Pod in 8, 8, 4 and 7 of them. A second run with this fix gave 0 of 20 again.

[`shop-fix.yaml`](examples/shop-fix.yaml) is an earlier attempt. It spreads the two Pods by machine only and adds no machine. With it, `payments` still had no ready Pod in 3 of 20 copies, and `orders`, which was never down before, had none in 2 of 20.

To use your own cluster, take a snapshot first. It never reads Secrets or ConfigMaps.

```shell
./rehearse snapshot cluster.json
./rehearse upgrade cluster.json
./rehearse crash cluster.json --zones
```

[Use rehearse](docs/usage.md) describes all commands and flags, what a snapshot contains, and how to run your own controllers in the copies.

## How it works inside

![rehearse reads production and saves a snapshot in cluster.json. It loads the snapshot into 20 copies on a laptop. Each copy has a real etcd, scheduler, controllers and API server, and KWOK simulates three zones. A crash takes zone a away, with orders and payments in it. rehearse watches every Pod and reports what went down, in how many copies. A fix.yaml goes into a second run.](docs/images/system-design.png)

Each copy is a real Kubernetes control plane. It runs as a few plain programs, without Docker. KWOK plays the machines and containers, so a copy needs about 700 MB of memory. To crash a zone, `rehearse` stops the heartbeats of its machines, and Kubernetes then treats them as lost.

The copies run three at a time, and the whole run of one copy in the example takes about 20 seconds.

## Why many copies

Kubernetes makes some choices by chance. When an important Pod needs room and several others could make way, the scheduler picks almost at random. The same crash can then hurt a different service each time, so `rehearse` counts how often each result happens.

![A table of seven services in 20 copies that lost zone c. payments is down in 8 copies, and the other services end with fewer Pods in different copies.](docs/images/every-copy.png)

| Result | Meaning |
|---|---|
| fine | At least one Pod was ready the whole time, and as many Pods are ready as before |
| short | Some Pods were ready the whole time, but fewer are ready at the end |
| interrupted | At some moment no Pod was ready, and at least one came back |
| down | No Pod is ready at the end |

A copy that breaks or never comes to rest counts as "no result", never as a pass.

## Compared with a real cluster

I saved the prediction, made the same event happen on a real test cluster, and compared. In 14 of 15 events, at least one copy ended exactly like the real cluster, down to the number of ready Pods of every service. [All 15 events](check/README.md) are listed, with the miss.

In one of these events, a crash hurt a service in another zone:

![Zone b is lost. After 5 minutes and 44 seconds, a Pod of fraud with higher priority starts in zone c, and payments, which had nothing in zone b, is down.](docs/images/bystander.png)

All machines were full, and `fraud` has a higher priority than `payments`. I built this layout for the test. All 20 copies predicted the result.

## More tests

- [Public outages](outages/README.md): three cluster changes that went wrong at DFDS and at the UK Ministry of Justice in 2024 and 2025. The copies show one of them clearly, one partly, and one only after I added a condition.
- [Files that AI models wrote](ai/README.md): 36 clusters with 484 apps, upgraded and crashed. Almost every outage hit an app with a single Pod.

## What it cannot see

- Problems inside your containers, the network, DNS and real memory use.
- Autoscalers, admission webhooks and custom controllers, unless you [start them next to the copies](docs/usage.md#run-your-own-controllers).
- How long a new machine needs to start. In a copy it is ready at once.
- How long an outage lasts. Waiting times are shortened.

## License

[Apache 2.0](LICENSE)
