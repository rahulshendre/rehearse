package rehearse

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestJudge(t *testing.T) {
	for _, c := range []struct {
		before, lowest, after int
		want                  Result
	}{
		{3, 3, 3, Fine},
		{3, 1, 3, Fine},
		{3, 0, 3, Interrupted},
		{3, 0, 2, Interrupted},
		{3, 1, 2, Short},
		{3, 0, 0, Down},
		{1, 0, 1, Interrupted},
		{0, 0, 0, Fine},
	} {
		if got := judge(c.before, c.lowest, c.after); got != c.want {
			t.Errorf("judge(%d, %d, %d) = %s, want %s", c.before, c.lowest, c.after, got, c.want)
		}
	}
}

func TestSummarizeKeepsTheWorstRun(t *testing.T) {
	r := Summarize([]Run{
		{Effects: []Effect{{Workload: "a", Result: Interrupted}, {Workload: "b"}}},
		{Effects: []Effect{{Workload: "a", Result: Down, Why: "no room"}, {Workload: "b"}}},
		{Effects: []Effect{{Workload: "a"}, {Workload: "b"}}},
	})
	if r.Runs != 3 || len(r.Lines) != 1 {
		t.Fatalf("got %+v", r)
	}
	if l := r.Lines[0]; l.Hurt != 2 || l.Worst.Result != Down || l.Worst.Why != "no room" {
		t.Errorf("got %+v", l)
	}
}

func TestUnknownIsNeverAPass(t *testing.T) {
	r := Summarize([]Run{{Effects: []Effect{{Workload: "a"}}}, {Unknown: "still moving"}})
	if r.Runs != 1 || len(r.Unknown) != 1 || r.Passed() {
		t.Errorf("got %+v", r)
	}
	if (Report{}).Passed() {
		t.Error("a report without runs passed")
	}
}

func TestStuckChangeIsNeverAPass(t *testing.T) {
	r := Summarize([]Run{{Effects: []Effect{{Workload: "a"}}}, {Stuck: "no room"}})
	if r.Runs != 1 || r.Copies() != 2 || r.Passed() {
		t.Errorf("got %+v", r)
	}
}

func TestStaysForever(t *testing.T) {
	limited := int64(300)
	for name, c := range map[string]struct {
		toleration corev1.Toleration
		want       bool
	}{
		"daemonset": {corev1.Toleration{Key: corev1.TaintNodeUnreachable, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute}, true},
		"anything":  {corev1.Toleration{Operator: corev1.TolerationOpExists}, true},
		"default":   {corev1.Toleration{Key: corev1.TaintNodeUnreachable, Operator: corev1.TolerationOpExists, TolerationSeconds: &limited}, false},
		"other":     {corev1.Toleration{Key: "gpu", Operator: corev1.TolerationOpExists}, false},
	} {
		pod := &corev1.Pod{Spec: corev1.PodSpec{Tolerations: []corev1.Toleration{c.toleration}}}
		if got := staysForever(pod); got != c.want {
			t.Errorf("%s: got %v", name, got)
		}
	}
}

func TestFirstNewMachinesCoverEveryZone(t *testing.T) {
	var nodes []corev1.Node
	for _, n := range []string{"a1", "a2", "a3", "b1", "c1"} {
		nodes = append(nodes, corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: n, Labels: map[string]string{corev1.LabelTopologyZone: n[:1]}}})
	}
	got, zones := byZone(nodes)
	order := ""
	for _, n := range got {
		order += n.Name + " "
	}
	if zones != 3 || order != "a1 b1 c1 a2 a3 " {
		t.Errorf("got %d zones, order %q", zones, order)
	}
}

func TestSuccessorKeepsMoreForItself(t *testing.T) {
	old := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{corev1.LabelHostname: "n1", "disk": "ssd"}},
		Spec:       corev1.NodeSpec{Unschedulable: true, Taints: []corev1.Taint{{Key: corev1.TaintNodeUnschedulable}, {Key: "gpu"}}},
		Status:     corev1.NodeStatus{Allocatable: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("16Gi")}},
	}
	n := Upgrade{ReserveMemory: resource.MustParse("1Gi")}.successor(old)
	if q := n.Status.Allocatable[corev1.ResourceMemory]; q.String() != "15Gi" {
		t.Errorf("allocatable memory is %s", q.String())
	}
	if n.Spec.Unschedulable || len(n.Spec.Taints) != 1 || n.Labels[corev1.LabelHostname] != "n1-new" || n.Labels["disk"] != "ssd" {
		t.Errorf("got %+v", n)
	}
	if q := old.Status.Allocatable[corev1.ResourceMemory]; q.String() != "16Gi" {
		t.Error("the old machine changed")
	}
}

func TestImpatientLeavesTheOriginalAlone(t *testing.T) {
	limited := map[string]any{"key": corev1.TaintNodeUnreachable, "tolerationSeconds": 300}
	pod := map[string]any{"kind": "Pod", "spec": map[string]any{"tolerations": []any{limited, map[string]any{"key": "x", "tolerationSeconds": 300}}}}
	out := shorten(pod).(map[string]any)["spec"].(map[string]any)["tolerations"].([]any)
	if out[0].(map[string]any)["tolerationSeconds"] != 3 || out[1].(map[string]any)["tolerationSeconds"] != 300 || limited["tolerationSeconds"] != 300 {
		t.Errorf("got %v, original %v", out, limited)
	}
}
