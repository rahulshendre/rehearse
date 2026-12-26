# Replays of public outages

Two teams published what went wrong during three of their cluster changes. This folder rebuilds those changes on copies and checks whether `rehearse` shows the same problem.

The write-ups do not say which services ran or how full the clusters were. Every service in these files is made up, and so are the numbers marked as "ours" below. A replay shows that a change can cause the reported problem. It does not prove what happened that day.

Each replay ran in 20 copies on 25 or 26 December 2026, next to 20 copies without the cause.

| Outage | With the cause | Without it | Shown? |
|---|---|---|---|
| DFDS, April 2024 | Services with one Pod interrupted in 20 of 20 | Fine in 20 of 20 | Yes |
| DFDS, March 2025 | At least one service short of Pods in 20 of 20 | The same in 3 of 20 | Partly |
| Ministry of Justice, March 2025, normal upgrade | At most 1 of 62 services with three Pods lost all of them | None did | No |
| Ministry of Justice, March 2025, new machines stop joining | 31 to 37 of 62 services with three Pods lost all of them, in every copy | None did | Yes |

## DFDS, April 2024: services with one Pod

[Write-up](https://github.com/dfds/postmortems/blob/master/PM2024-002%20-%20PODs%20not%20able%20to%20start%20while%20being%20moved%20to%20new%20nodes%20during%20AMI%20update.md). A new machine image moved every Pod to another machine. Production services with a single Pod went down, and DFDS advised its teams to stop using single Pods.

```shell
./rehearse upgrade outages/dfds-2024.yaml --extra 5 --with outages/dfds-2024-fix.yaml
```

DFDS also suspected a limit on image pulls. Copies do not pull images, so the replay says nothing about that part.

- From public sources: five new machines at once, and the machine size of their test cluster.
- Ours: nine machines and all services.

## DFDS, March 2025: machines that keep more memory

[Write-up](https://github.com/dfds/postmortems/blob/master/PM2025-001%20-%20Node%20system%20resource%20starvation%20and%20scheduling%20capacity.md). Machines ran out of memory, so DFDS reserved more of it for the system. After that, some Pods of customers found no room and stayed pending.

```shell
./rehearse upgrade outages/dfds-2025.yaml --reserve-memory 1536Mi
./rehearse upgrade outages/dfds-2025.yaml
```

With the extra reserve, the service with small Pods was short in 14 copies, the medium one in 14 and the large one in 9. Without it, the large service was short in 3 copies, because its Pods need 4Gi in one piece and a cluster this full does not always have that. The cause makes the problem certain, but it is not the only way to get it.

- From public sources: the machine size of their test cluster.
- Ours: nine machines, all services, 90% of the memory in use, and 1.5Gi of extra reserve. The write-up does not give the last two numbers.

At 90% you can also find this problem with a calculator: the services ask for 113Gi, and 112.5Gi are left. The copies add which services lose, and how often.

## Ministry of Justice, March 2025: the Descheduler during an upgrade

[Write-up](https://github.com/ministryofjustice/cloud-platform/blob/main/source/incidents/2025-03-18-aws-eks-upgrade-to-1-30.html.md.erb). During an upgrade of Amazon EKS, the old machines were cordoned. The [Descheduler](https://github.com/kubernetes-sigs/descheduler) then evicted the Pods of those machines, and services in production went down.

This replay needs the Descheduler, version 0.31.0. Build `./cmd/descheduler` from [its source](https://github.com/kubernetes-sigs/descheduler/tree/v0.31.0) and put the program in your `PATH`. The build needs several gigabytes of free disk space.

```shell
./rehearse upgrade outages/moj-2025.yaml --extra 2 \
  --alongside "outages/descheduler.sh outages/moj-2025-descheduler.yaml"
```

The first replay did not show the outage. The Descheduler evicted about 117 Pods from cordoned machines in each copy, but new machines arrived in time to take them.

The write-up mentions new machines that were stuck and had to be deleted. The second replay adds that: two new machines join and no more follow.

```shell
./rehearse upgrade outages/moj-2025.yaml --extra 2 --stall 20m \
  --alongside "outages/descheduler.sh outages/moj-2025-descheduler.yaml"
```

Now at least half of the services with three Pods lose all of them. The one service with a PodDisruptionBudget kept two of its three Pods in every copy. To see the same upgrade without the cause, use `moj-2025-descheduler-off.yaml`, which switches off one plugin, `RemovePodsViolatingNodeTaints`.

The second replay was added after the first one failed, so read the two together.

- From public sources: the machine size, three zones, and the settings of the Descheduler.
- Ours: 21 machines instead of 65, all services, 58% of the memory in use, and the number of machines that join before the upgrade hangs.

The policy file is what Helm renders from the [public settings](https://github.com/ministryofjustice/cloud-platform-terraform-descheduler/blob/0.9.1/templates/descheduler.yaml.tpl) with chart 0.31.0. Those settings switch the plugin off, but under a key that this chart version does not read. The plugin therefore runs with the defaults of the chart. The write-up does not name this as the reason.

## What makes the replays milder than reality

- New machines are ready at once.
- A copy runs 20 times faster than a real cluster, but evictions do not. The Descheduler evicts about 10 Pods per second in a copy, and 100 would match the faster clock.

## Count the results

```shell
./rehearse upgrade outages/dfds-2024.yaml --extra 5 --json > result.json
python3 outages/count.py result.json
```
