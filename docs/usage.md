# Use rehearse

## Commands

| Command | What it does |
|---|---|
| `rehearse snapshot <file>` | Reads the cluster of your current context and writes it to `<file>` |
| `rehearse upgrade <file>` | Replaces every machine by a new one, the way [Amazon EKS documents it](https://docs.aws.amazon.com/eks/latest/userguide/managed-node-update-behavior.html) |
| `rehearse drain <file>` | Empties each machine in turn, as `kubectl drain` does |
| `rehearse crash <file>` | Loses each machine in turn, or each zone with `--zones` |

`<file>` is a snapshot, or YAML that you write by hand.

| Flag | What it does |
|---|---|
| `--with <changes>` | Runs the same events again with your changes |
| `--only <name>` | Tries one machine, or one zone with `--zones` |
| `--runs <number>` | Number of copies for each event. The default is 20 |
| `--parallel <number>` | Copies that run at the same time. Each needs about 700 MB of memory. The default is 3 |
| `--json` | Prints one line of JSON for each event |

Run a command with `--help` to see all flags.

If your changes cannot roll out, for example because a Pod finds no room, the report says so. Such a copy never counts as a pass.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Every copy gave a result, and every service was fine |
| 1 | At least one service was hurt, or a copy gave no result |
| 2 | The command could not run |

With `--with`, only the run with your changes decides between 0 and 1. A pipeline can use this to stop a change that hurts a service.

## What a snapshot contains

`rehearse snapshot` uses list calls and changes nothing in your cluster. It never reads Secrets or ConfigMaps. It drops environment variables, commands, image names and nearly all annotations before it writes the file. Names, labels and the size of your services stay in it, so treat the file as internal.

A Pod that runs but is not ready stays that way in every copy, until Kubernetes replaces it.

## Crash after an upgrade

`rehearse crash <file> --zones --after-upgrade` sends every copy through an upgrade before it loses a zone. An upgrade moves all Pods, so a cluster that survives today can have its Pods in worse places afterwards.

## Upgrades that go wrong

`--stall <time>` makes an upgrade hang: the first new machines join, no more follow, and the old ones take no new Pods for that long.

`--reserve-memory <amount>` and `--reserve-cpu <amount>` make each new machine keep more for itself than the old one did.

## Run your own controllers

A copy contains only the controllers of Kubernetes itself. `--alongside "<command>"` starts one more program next to each copy, such as the Descheduler. `KUBECONFIG` leads the program to the copy, not to your cluster. Pass the variable on if your program does not read it.

Waiting times in a copy are 20 times shorter, so shorten the intervals of your program as well. [`outages/descheduler.sh`](../outages/descheduler.sh) is an example.

If the program stops, that copy counts as "no result".
