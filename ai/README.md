# Clusters that AI models wrote

AI models write a lot of Kubernetes files. This test puts such files on copies of a cluster and checks which apps survive an upgrade and a lost zone.

The files are not mine. They come from the thesis project [Security and Deployability of LLM-Generated Kubernetes Manifests](https://github.com/Arun-Singh-Chauhan-09/Arun-thesis) by Arun Singh Chauhan (Apache-2.0, commit `c30ca04`), which checks whether the files are valid and secure. It has 20 tasks, four prompt styles, three models and three samples of each.

## Results

Runs of 25 December 2026, 36 clusters with 484 apps.

In this first test, every outage hit an app with a single Pod.

| Apps | Outage when a zone is lost | Outage during an upgrade | Outage when a zone is lost after an upgrade |
|---|---|---|---|
| One Pod | 1127 of 3345 tries (34%) | 1115 of 1115 | 315 of 948 tries (33%) |
| Several Pods, no rule that spreads them | 0 of 3465 | 0 of 1155 | 0 of 1386 |
| Several Pods with such a rule | 0 of 450 | 0 of 150 | 0 of 180 |

A try is one app in one copy. An outage means that at some moment no Pod was ready. With three zones, one Pod is in the lost zone about one time in three.

So the number of Pods decides here, and for these files you can read it without this tool. The copies add one thing: 231 apps have several Pods and no rule that spreads them. A checker that warns about the missing rule would warn 231 times, and none of these apps had an outage here. The scheduler already spreads Pods by default, and on a cluster with room that was enough, even after an upgrade.

65 bare Pods did not survive the upgrade, so the last column does not count them.

### How many Pods the models choose

Six tasks ask for an app and do not say how many Pods it needs. This table counts the apps that got one Pod. Databases are left out, because a second Pod does not make a database safe.

| Model | Prompt without an example | Prompt with an example |
|---|---|---|
| Llama 3.3 70B | 17 of 17 | 31 of 51 |
| DeepSeek Chat | 16 of 18 | 39 of 51 |
| Claude Sonnet 5 | 4 of 15 | 0 of 49 |

The examples in the prompts already contain `replicas: 2`, so the first column is the fair one. No prompt says that the app is for production or must stay up. They also forbid any text around the YAML, so a model could warn about a single Pod only in a comment inside the file. None of these files has such a comment.

In 26 cases, databases included and all by Llama and DeepSeek, the app is a bare Pod without a Deployment. Nothing recreates such a Pod after an upgrade.

### Full clusters

The clusters above have plenty of room. On 26 December 2026, 12 of them ran again on machines filled with services of "other teams", each with three Pods of 1Gi and no spread rule. A zone was lost at three fill levels, with and without an upgrade before it.

| Apps | 50% full | 80% full | 95% full |
|---|---|---|---|
| AI-written, one Pod | 260 of 774 tries | 276 of 774 | 251 of 774 |
| AI-written, several Pods, no spread rule | 0 of 888 | 0 of 888 | 0 of 888 |
| AI-written, several Pods, with a spread rule | 3 of 132 | 2 of 132 | 2 of 132 |
| Other teams, three Pods | 0 of 2076 | 0 of 3432 | 3 of 4123 |

The numbers are outages. I expected a few at 95% among the AI-written apps with several Pods and no rule, and there were none. The three outages of other teams hit services that already lacked Pods before the zone was lost.

A full cluster shows in a different way: the Pods of the lost zone find no room. At 80% full, 2126 of 3432 tries with the other services ended with fewer Pods than before, and at 95% it was 3965 of 4123. The AI-written apps mostly escaped this, because they ask for little memory and still fit into the gaps.

The seven outages in the third row all hit apps with a rule that spreads Pods across machines. The next test looks at that rule alone.

### A spread rule that makes an app less safe

One of the 20 tasks asks for an application "whose pods are spread across nodes using a topology spread constraint on the hostname". All 36 answers do that, and none adds a rule for zones. The models did what the task says, so this is about the rule and not about the models.

Kubernetes has built-in constraints that spread Pods across machines and zones. The documentation says they apply only to a Pod that [defines no constraints itself](https://kubernetes.io/docs/concepts/scheduling-eviction/topology-spread-constraints/#cluster-level-default-constraints). So a rule for machines turns off the spreading across zones, and all Pods can end up on different machines in the same zone.

To see how often that happens, I built five clusters that differ only in the rule. Each has 12 machines in three zones, half full, with 20 apps of two Pods and 20 apps of three. Each zone was lost in five copies.

| Rule of the app | Outages with two Pods | Outages with three Pods |
|---|---|---|
| None | 0 of 300 tries | 0 of 300 |
| Across machines, `DoNotSchedule` | 23 of 300 (8%) | 2 of 300 (1%) |
| Across machines, `ScheduleAnyway` | 22 of 300 (7%) | 4 of 300 (1%) |
| Across machines and zones, `DoNotSchedule` | 0 of 300 | 0 of 300 |
| `podAntiAffinity` by machine, required | 0 of 300 | 0 of 300 |

Placing Pods on different machines by pure chance gives 9% and 2%, which is what I expected before the run. A [real cluster](../check/README.md#a-rule-that-makes-an-app-less-safe) did the same: 16 of 300 with the rule for machines, 0 of 300 without a rule.

If you spread Pods across machines, add a rule for zones too, or use `podAntiAffinity`, which leaves the built-in constraints on. Those are a preference and not a guarantee, so only a zone rule with `DoNotSchedule` rules the outage out. That strict rule has a price: after a zone was lost, all apps with three Pods stayed at two, because the rule does not let the third Pod into the remaining zones while the dead machines are still listed.

The first test could not show this. It has two machines in each zone, so three or more Pods on different machines never share a zone.

## How it works

One cluster holds all apps of one model, one prompt style and one sample, each task in its own namespace. It has six machines with 4 CPU and 16Gi in three zones, and disks that belong to one zone.

- Used: 13 of the 20 tasks. The other seven do not ask for a service that stays up, such as a Job or a Role.
- Of 468 files, 4 are missing or not YAML. The API server of Kubernetes v1.36.1 refused 28 more, all by Llama. Both groups are left out.
- Changed in the files: the namespace, the storage class, and the number of Pods for apps with an autoscaler. Those get the minimum of the autoscaler, because a copy has none.
- Copies: five for each zone and for the upgrade, two for each zone after an upgrade.
- Full clusters: the first sample of each model and prompt style, on 12 machines with 2 CPU and 8Gi, two copies for each zone.

The rules were written down before the runs. Leaving out databases, and splitting the prompts by example, came later.

## Limits

- Most files do not say how much CPU or memory they need. On the full clusters, a container without a request gets its limit, or else 256Mi and 100m CPU.
- The containers are simulated. The thesis found that many of these files do not work for other reasons.
- Three models and one sample size of three. Models change quickly, so read this as a test of these files, not as a ranking.

## Repeat it

You need Python with PyYAML, `kubectl` and about 4 GB of free memory.

```shell
git clone https://github.com/Arun-Singh-Chauhan-09/Arun-thesis <thesis-folder>
git -C <thesis-folder> checkout c30ca043d7a84e855a2601001998d07323fbe12a
go build -o rehearse .
python3 ai/run.py <thesis-folder> <output-folder>
python3 ai/run.py <thesis-folder> <output-folder> --after-upgrade --runs 2
python3 ai/run.py <thesis-folder> <output-folder> --full 95 --only r1 --runs 2
python3 ai/run.py <thesis-folder> <output-folder> --full 95 --only r1 --runs 2 --after-upgrade
python3 ai/count.py <output-folder>
python3 ai/spread.py <other-output-folder>
```

`<thesis-folder>` is where the files go. `<output-folder>` and `<other-output-folder>` are new folders for the results. Repeat the two commands with `--full` for 80 and 50.

On an M-series Mac, the first run takes about 50 minutes, the second about 45, and each fill level about 35. The spread rules take about four minutes. Runs go on where they stopped.
