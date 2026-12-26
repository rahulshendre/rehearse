# Predictions against a real cluster

A copy is only useful if the real cluster does the same. These tests make the event happen on a real [kind](https://kind.sigs.k8s.io/) cluster and compare. The cluster runs Kubernetes v1.36.1 with six worker machines in three zones.

`rehearse` always saves its prediction first. Then the machines are drained with `kubectl drain`, or frozen to act as dead, with the normal waiting times of Kubernetes. The scripts that watch the real cluster share no code with `rehearse`.

## Fifteen events

The table counts the copies that ended exactly like the real cluster: the same result and the same number of ready Pods for every service.

| Real event | Copies that match |
|---|---|
| Drain `worker` | 5 of 5 |
| Drain `worker2` | 0 of 5 |
| Drain `worker3` | 5 of 5 |
| Drain `worker4` | 3 of 5 |
| Drain `worker5` | 20 of 20 |
| Drain `worker6` | 12 of 20 |
| Lose `worker` | 20 of 20 |
| Lose `worker2` | 7 of 20 |
| Lose `worker3` | 10 of 20 |
| Lose zone a, first time | 20 of 20 |
| Lose zone a, second time | 20 of 20 |
| Lose zone b | 3 of 20 |
| Lose zone c, first time | 1 of 20 |
| Lose zone c, second time | 1 of 20 |
| Lose zone b, with `bystander.yaml` | 20 of 20 |

- In 14 of 15 events, at least one copy ended exactly like the real cluster.
- In 7 of 15 events, every copy agreed, and the real cluster did the same each time.
- The one miss, `worker2`, had only 5 copies. Twenty later copies of the same snapshot gave the real outcome 12 times, so it was chance. It still counts as a miss, and it is why the default is 20 copies.

Low numbers, such as 1 of 20, do not mean that the copies are wrong. When a Pod with high priority needs room, the scheduler picks almost at random between the Pods that could make way. One real cluster shows one of these outcomes, and the copies show how many there are.

## A crash that hurts a service in another zone

`bystander.yaml` is a layout made for one question: can a crash hurt a service that has nothing there? Zone b was lost, and `payments` ran in zone c. After 5 minutes and 44 seconds, Kubernetes moved a more important Pod to zone c and pushed `payments` out. All 20 copies had predicted that.

## A rule that makes an app less safe

Copies showed that a spread rule for machines alone can put both Pods of an app in the same zone, as [this test](../ai/README.md#a-spread-rule-that-makes-an-app-less-safe) describes. `spread.py` checks that on the real cluster: 20 apps with two Pods and no rule, next to 20 apps with two Pods and the rule. In each of 15 rounds, all Pods are placed again and one zone is lost.

| Apps with two Pods | Real cluster | Copies |
|---|---|---|
| No rule | 0 of 300 went down | 0 of 1200 went down |
| Rule for machines | 16 of 300 went down (5.3%) | 41 of 1200 went down (3.4%) |

In 34 of the 300 real tries with the rule, both Pods were in one zone. An app went down exactly when that zone was the lost one. Pure chance would give 60 of 300 in one zone and 20 of 300 down, so the real scheduler placed the Pods better than chance, and still not safely.

The copies show the same effect a little less often. With numbers this small, chance alone can explain the difference.

The copies in this table ran after the real rounds, and each of them placed the Pods again. A prediction that was saved before the rounds started from the placement at that moment. It said which three of the 20 apps would go down, and with which zone, but one placement is too little to compare percentages.

The machines of this cluster are containers on one laptop. All 15 rounds gave a result.

## Limits

This is one small cluster, and the containers of its apps do nothing.

## Repeat it

You need rootful Podman, `kind`, `kubectl` and Python. The scripts freeze machines with `podman pause`.

```shell
KIND_EXPERIMENTAL_PROVIDER=podman kind create cluster --config check/kind.yaml
python3 check/check.py check/shop.yaml drain:rehearse-worker crash:zone-a
python3 check/spread.py <output-folder>
```
