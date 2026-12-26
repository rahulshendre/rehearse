package rehearse

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rahulshendre/rehearse/internal/kube"
	"github.com/rahulshendre/rehearse/internal/snapshot"
)

const twoMachines = `
{apiVersion: v1, kind: Node, metadata: {name: n1, labels: {kubernetes.io/hostname: n1}}, status: {allocatable: {cpu: "4", memory: 4Gi, pods: "50"}}}
---
{apiVersion: v1, kind: Node, metadata: {name: n2, labels: {kubernetes.io/hostname: n2}}, status: {allocatable: {cpu: "4", memory: 4Gi, pods: "50"}}}
---
{apiVersion: scheduling.k8s.io/v1, kind: PriorityClass, metadata: {name: high}, value: 1000}
`

func workload(kind, name, replicas, spec string) string {
	return `
---
{apiVersion: apps/v1, kind: ` + kind + `, metadata: {name: ` + name + `}, spec: {replicas: ` + replicas + `, serviceName: x, selector: {matchLabels: {app: ` + name + `}},
  template: {metadata: {labels: {app: ` + name + `}}, spec: {` + spec + `}}}}
`
}

const small = `containers: [{name: c, image: i, resources: {requests: {memory: 100Mi}}}]`

// Each case has one right answer, whatever the scheduler picks.
func TestRealKubernetes(t *testing.T) {
	if testing.Short() {
		t.Skip("starts real Kubernetes processes")
	}
	spread := `topologySpreadConstraints: [{maxSkew: 1, topologyKey: kubernetes.io/hostname, whenUnsatisfiable: DoNotSchedule, labelSelector: {matchLabels: {app: two}}}], `
	upgrade := Upgrade{AtOnce: 1, PodStart: 20 * time.Second}
	cases := map[string]struct {
		cluster string
		event   Event
		want    map[string]Result
		why     string
		blocked string
		// elsewhere names a workload that is hurt without having been there.
		elsewhere string
	}{
		"upgrade interrupts a single Pod": {
			cluster: workload("Deployment", "one", "1", small),
			event:   upgrade,
			want:    map[string]Result{"Deployment default/one": Interrupted},
			why:     "its only Pod had to move",
		},
		"an upgrade that hangs moves nothing by itself": {
			cluster: workload("Deployment", "one", "1", small),
			event:   Upgrade{AtOnce: 1, Extra: 1, PodStart: 20 * time.Second, Stall: 20 * time.Second},
		},
		"upgrade spares two spread Pods": {
			cluster: workload("Deployment", "two", "2", spread+small),
			event:   upgrade,
		},
		"a budget without slack blocks the upgrade": {
			cluster: workload("Deployment", "one", "1", small) + `
---
{apiVersion: policy/v1, kind: PodDisruptionBudget, metadata: {name: keep-one}, spec: {minAvailable: 1, selector: {matchLabels: {app: one}}}}`,
			event:   upgrade,
			blocked: "The disruption budget keep-one needs 1 healthy pods",
		},
		"a drain moves a single Pod": {
			cluster: workload("Deployment", "one", "1", `affinity: {nodeAffinity: {preferredDuringSchedulingIgnoredDuringExecution: [{weight: 100, preference: {matchExpressions: [{key: kubernetes.io/hostname, operator: In, values: [n1]}]}}]}}, `+small),
			event:   Drain{Node: "n1", PodStart: 20 * time.Second},
			want:    map[string]Result{"Deployment default/one": Interrupted},
			why:     "its only Pod had to move",
		},
		"a bare Pod does not come back": {
			cluster: `
---
{apiVersion: v1, kind: Pod, metadata: {name: alone}, spec: {nodeName: n1, ` + small + `}}`,
			event: Crash{Node: "n1"},
			want:  map[string]Result{"Pod default/alone": Down},
			why:   "nothing recreates a Pod",
		},
		"a StatefulSet waits for its dead machine": {
			cluster: workload("StatefulSet", "db", "1", `nodeSelector: {kubernetes.io/hostname: n1}, `+small),
			event:   Crash{Node: "n1"},
			want:    map[string]Result{"StatefulSet default/db": Down},
			why:     "does not replace db-0",
		},
		"a crash elsewhere pushes a healthy Pod out": {
			cluster: workload("Deployment", "vip", "1", `priorityClassName: high, affinity: {nodeAffinity: {preferredDuringSchedulingIgnoredDuringExecution: [{weight: 100, preference: {matchExpressions: [{key: kubernetes.io/hostname, operator: In, values: [n1]}]}}]}}, containers: [{name: c, image: i, resources: {requests: {memory: 3Gi}}}]`) +
				workload("Deployment", "victim", "1", `nodeSelector: {kubernetes.io/hostname: n2}, containers: [{name: c, image: i, resources: {requests: {memory: 3Gi}}}]`),
			event: Crash{Node: "n1"},
			want:  map[string]Result{"Deployment default/vip": Interrupted, "Deployment default/victim": Down},
			why:   "pushed out by a Pod with higher priority",

			elsewhere: "Deployment default/victim",
		},
	}
	bin, err := kube.Binaries(t.Context(), os.Stderr)
	if err != nil {
		t.Skip(err)
	}
	slots := make(chan struct{}, 3)
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			slots <- struct{}{}
			defer func() { <-slots }()
			file := filepath.Join(t.TempDir(), "cluster.yaml")
			if err := os.WriteFile(file, []byte(twoMachines+c.cluster), 0o600); err != nil {
				t.Fatal(err)
			}
			objects, err := snapshot.Load(file)
			if err != nil {
				t.Fatal(err)
			}
			run, err := Runner{Bin: bin}.once(context.Background(), objects, nil, c.event)
			if err != nil || run.Unknown != "" {
				t.Fatalf("no result: %v %s", err, run.Unknown)
			}
			if c.blocked == "" && run.Blocked != "" || !strings.Contains(run.Blocked, c.blocked) {
				t.Errorf("blocked: %q, want %q", run.Blocked, c.blocked)
			}
			why := ""
			if len(run.Effects) == 0 {
				t.Error("nothing was judged")
			}
			for _, e := range run.Effects {
				if e.Result != c.want[e.Workload] {
					t.Errorf("%s is %s, want %s", e.Workload, e.Result, c.want[e.Workload])
				}
				if e.Elsewhere != (e.Workload == c.elsewhere) {
					t.Errorf("%s: Elsewhere is %t", e.Workload, e.Elsewhere)
				}
				why += e.Why + "\n"
			}
			if !strings.Contains(why, c.why) {
				t.Errorf("reasons are %q, want %q", why, c.why)
			}
		})
	}
}

func TestAlongside(t *testing.T) {
	if testing.Short() {
		t.Skip("starts real Kubernetes processes")
	}
	bin, err := kube.Binaries(t.Context(), os.Stderr)
	if err != nil {
		t.Skip(err)
	}
	file := filepath.Join(t.TempDir(), "cluster.yaml")
	if err := os.WriteFile(file, []byte(twoMachines+workload("Deployment", "one", "1", small)), 0o600); err != nil {
		t.Fatal(err)
	}
	objects, err := snapshot.Load(file)
	if err != nil {
		t.Fatal(err)
	}
	event := Drain{Node: "n1", PodStart: 20 * time.Second}

	seen := filepath.Join(t.TempDir(), "seen")
	r := Runner{Bin: bin, Alongside: []string{"sh", "-c", `cp "$KUBECONFIG" "$0" && exec sleep 300`, seen}}
	run, err := r.once(t.Context(), objects, nil, event)
	if err != nil || run.Unknown != "" {
		t.Errorf("no result: %v %s", err, run.Unknown)
	}
	if config, err := os.ReadFile(seen); err != nil || !strings.Contains(string(config), "https://127.0.0.1:") {
		t.Errorf("the program did not get the address of the copy: %v", err)
	}

	r.Alongside = []string{"sh", "-c", "echo bad settings; exit 1"}
	run, err = r.once(t.Context(), objects, nil, event)
	if err != nil || !strings.Contains(run.Unknown, "bad settings") {
		t.Errorf("a program that stopped must give no result: %v %q", err, run.Unknown)
	}
}

// The upgrade removes a Pod that nothing recreates. If the crash still finds
// it, there was no upgrade.
func TestCrashAfterUpgrade(t *testing.T) {
	if testing.Short() {
		t.Skip("starts real Kubernetes processes")
	}
	bin, err := kube.Binaries(t.Context(), os.Stderr)
	if err != nil {
		t.Skip(err)
	}
	zones := strings.NewReplacer("hostname: n1", "hostname: n1, topology.kubernetes.io/zone: a", "hostname: n2", "hostname: n2, topology.kubernetes.io/zone: b")
	spread := `topologySpreadConstraints: [{maxSkew: 1, topologyKey: topology.kubernetes.io/zone, whenUnsatisfiable: DoNotSchedule, labelSelector: {matchLabels: {app: two}}}], `
	file := filepath.Join(t.TempDir(), "cluster.yaml")
	cluster := zones.Replace(twoMachines) + workload("Deployment", "two", "2", spread+small) + `
---
{apiVersion: v1, kind: Pod, metadata: {name: alone}, spec: {nodeName: n1, ` + small + `}}`
	if err := os.WriteFile(file, []byte(cluster), 0o600); err != nil {
		t.Fatal(err)
	}
	objects, err := snapshot.Load(file)
	if err != nil {
		t.Fatal(err)
	}
	r := Runner{Bin: bin, First: BeforeCrash(Upgrade{AtOnce: 1})}
	run, err := r.once(t.Context(), objects, nil, Crash{Zone: "a"})
	if err != nil || run.Unknown != "" {
		t.Fatalf("no result: %v %s", err, run.Unknown)
	}
	if len(run.Effects) != 1 || run.Effects[0].Workload != "Deployment default/two" || run.Effects[0].Result != Short {
		t.Errorf("want only the Deployment, short of one Pod, got %+v", run.Effects)
	}
}

// Real clusters nearly always have a Pod that runs and is not ready. It must
// not keep the copy waiting.
func TestBrokenPodStaysBroken(t *testing.T) {
	if testing.Short() {
		t.Skip("starts real Kubernetes processes")
	}
	bin, err := kube.Binaries(t.Context(), os.Stderr)
	if err != nil {
		t.Skip(err)
	}
	file := filepath.Join(t.TempDir(), "cluster.yaml")
	if err := os.WriteFile(file, []byte(twoMachines+workload("Deployment", "two", "2", small)), 0o600); err != nil {
		t.Fatal(err)
	}
	objects, err := snapshot.Load(file)
	if err != nil {
		t.Fatal(err)
	}
	_, objects = startAndRead(t, bin, objects)
	pod := objects[slices.IndexFunc(objects, func(o snapshot.Object) bool { return o.Kind() == "Pod" })]
	for _, c := range pod["status"].(map[string]any)["conditions"].([]any) {
		if c := c.(map[string]any); c["type"] == "Ready" {
			c["status"] = "False"
		}
	}
	other := map[any]string{"n1": "n2", "n2": "n1"}[pod.Spec()["nodeName"]]
	run, err := Runner{Bin: bin}.once(t.Context(), objects, nil, Crash{Node: other})
	if err != nil || run.Unknown != "" {
		t.Fatalf("no result: %v %s", err, run.Unknown)
	}
	if want := "Deployment default/two has 1 of 2 Pods"; !slices.Equal(run.Short, []string{want}) {
		t.Errorf("short before the event: %q, want %q", run.Short, want)
	}
}
