# Clusters that AI models wrote

AI models write a lot of Kubernetes files. This test puts such files on copies of a cluster and checks which apps survive an upgrade and a lost zone.

The files are not mine. They come from the thesis project [Security and Deployability of LLM-Generated Kubernetes Manifests](https://github.com/Arun-Singh-Chauhan-09/Arun-thesis) by Arun Singh Chauhan (Apache-2.0, commit `c30ca04`), which checks whether the files are valid and secure. It has 20 tasks, four prompt styles, three models and three samples of each.

## Results

Runs of 25 December 2026, 36 clusters with 484 apps.

Every outage hit an app with a single Pod.

| Apps | Outage when a zone is lost | Outage during an upgrade | Outage when a zone is lost after an upgrade |
|---|---|---|---|
| One Pod | 1127 of 3345 tries (34%) | 1115 of 1115 | 315 of 948 tries (33%) |
| Several Pods, no rule that spreads them | 0 of 3465 | 0 of 1155 | 0 of 1386 |
| Several Pods with such a rule | 0 of 450 | 0 of 150 | 0 of 180 |

A try is one app in one copy. An outage means that at some moment no Pod was ready. With three zones, one Pod is in the lost zone about one time in three.

So the number of Pods decides, and for these files you can read it without this tool. The copies add one thing: 231 apps have several Pods and no rule that spreads them. A checker that warns about the missing rule would warn 231 times, and none of these apps had an outage here. The scheduler already spreads Pods by default, and on a cluster with room that was enough, even after an upgrade.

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

## How it works

One cluster holds all apps of one model, one prompt style and one sample, each task in its own namespace. It has six machines with 4 CPU and 16Gi in three zones, and disks that belong to one zone.

- Used: 13 of the 20 tasks. The other seven do not ask for a service that stays up, such as a Job or a Role.
- Of 468 files, 4 are missing or not YAML. The API server of Kubernetes v1.36.1 refused 28 more, all by Llama. Both groups are left out.
- Changed in the files: the namespace, the storage class, and the number of Pods for apps with an autoscaler. Those get the minimum of the autoscaler, because a copy has none.
- Copies: five for each zone and for the upgrade, two for each zone after an upgrade.

The rules were written down before the runs. Leaving out databases, and splitting the prompts by example, came later.

## Limits

- The clusters have plenty of room, and most files do not say how much CPU or memory they need. On a full cluster, Pods end up in worse places.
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
python3 ai/count.py <output-folder>
```

`<thesis-folder>` is where the files go, and `<output-folder>` is a new folder for the results. The first run takes about 50 minutes on an M-series Mac, the second about 45. Both go on where they stopped.
