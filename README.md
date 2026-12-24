# rehearse

Try a cluster upgrade, a dead machine or a lost zone on copies of your Kubernetes cluster, and see which services go down. Then try your fix against the same event.

`rehearse` is a working name, and this is an early version.

## How it works

1. It reads your cluster with list calls. It never reads Secrets or ConfigMaps, and it drops environment variables, commands and annotations before it writes anything to disk.
2. It starts several private copies on your computer. Each copy runs the real Kubernetes API server, scheduler and controllers. The machines and containers are simulated by [KWOK](https://kwok.sigs.k8s.io/).
3. It makes the same event happen in every copy, waits until Kubernetes has nothing left to do, and reports what each service went through.

Kubernetes does not always make the same choice twice, so results say how often something happened, such as "down in 3 of 4".

## Try it

You need Go 1.26 and a Mac with Apple silicon. The first run downloads about 300 MB of Kubernetes programs.

```shell
go build -o rehearse .
./rehearse crash examples/shop.yaml --zones --with examples/shop-fix.yaml --runs 4
```

In the example shop, both Pods of `orders` are tied to zone a. `shop-fix.yaml` removes that tie. This is part of the output:

```none
lose zone a, 4 copies now and 4 with the change
                             NOW                         WITH shop-fix.yaml
  Deployment shop/orders     down in 4 of 4, 0/2 left    short in 3 of 4, 1/2 left

lose zone c, 4 copies now and 4 with the change
                             NOW                         WITH shop-fix.yaml
  Deployment shop/orders     fine in 4 of 4              down in 3 of 4, 0/2 left
```

The change protects `orders` from losing zone a, but both Pods can now land in zone c together. The other two files continue the story:

- `shop-fix-2.yaml` also spreads the Pods over zones. It often does not roll out at all: `4 Insufficient memory`.
- `shop-fix-3.yaml` adds one machine to make room. In 12 copies, no service went down in any zone. The change still did not roll out in one of them.

## Commands

| Command | What it does |
|---|---|
| `rehearse snapshot <file>` | Reads the cluster of your current context and writes it to `<file>` |
| `rehearse upgrade <file>` | Replaces every machine by a new one, the way [Amazon EKS documents it](https://docs.aws.amazon.com/eks/latest/userguide/managed-node-update-behavior.html) |
| `rehearse drain <file>` | Empties each machine in turn, as `kubectl drain` does |
| `rehearse crash <file>` | Loses each machine in turn, or each zone with `--zones` |

`<file>` is a snapshot, or YAML that you write by hand. Add `--with <changes>` to run the same events again with your changes. Run a command with `--help` to see all flags.

## What the results mean

| Result | Meaning |
|---|---|
| fine | At least one Pod was ready the whole time, and as many Pods are ready as before |
| interrupted | At some moment no Pod was ready, and the service recovered |
| short | The service still has ready Pods, but fewer than before |
| down | No Pod is ready at the end |

A copy that breaks or never comes to rest counts as "no result", never as a pass.

## What it cannot see

- Problems inside your containers, the network, DNS and real memory use.
- Autoscalers, admission webhooks and custom controllers. They are not part of a copy.
- How long an outage lasts. Waiting times are shortened.
