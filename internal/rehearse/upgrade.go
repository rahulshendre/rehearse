package rehearse

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/rahulshendre/rehearse/internal/kube"
)

// Upgrade replaces every worker machine by a new one. It follows the default
// strategy that Amazon EKS documents for managed node groups:
// https://docs.aws.amazon.com/eks/latest/userguide/managed-node-update-behavior.html
type Upgrade struct {
	// AtOnce is how many machines are emptied at the same time.
	AtOnce int
	// Extra is how many new machines start before the first old one is
	// emptied. Zero means two for each zone.
	Extra int
	// PodStart is how long a Pod needs to start in the real cluster.
	PodStart time.Duration
	// ReserveCPU and ReserveMemory are what a new machine keeps for itself on
	// top of what an old one keeps.
	ReserveCPU, ReserveMemory resource.Quantity
	// Stall makes the upgrade hang for this long after the first new machines:
	// no more of them join, and the old ones take no new Pods.
	Stall time.Duration
}

// pause is how long EKS waits between emptying a machine and removing it.
const pause = 60 * time.Second

// Labels that name the group of machines that a cloud upgrades together.
var poolLabels = []string{"eks.amazonaws.com/nodegroup", "cloud.google.com/gke-nodepool", "kubernetes.azure.com/agentpool"}

func (u Upgrade) options() kube.Options { return kube.Options{PodStart: u.PodStart / speedUp} }

// An upgrade replaces every machine.
func (Upgrade) hits(*watcher, string) bool { return true }

func (u Upgrade) happen(ctx context.Context, c *kube.Copy, w *watcher) (string, error) {
	list, err := c.Client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", err
	}
	pools := map[string][]corev1.Node{}
	for _, n := range list.Items {
		if _, control := n.Labels["node-role.kubernetes.io/control-plane"]; control {
			continue
		}
		pool := ""
		for _, l := range poolLabels {
			pool += n.Labels[l]
		}
		pools[pool] = append(pools[pool], n)
	}
	for _, pool := range slices.Sorted(maps.Keys(pools)) {
		if blocked, err := u.replace(ctx, c, w, pools[pool]); blocked != "" || err != nil {
			return blocked, err
		}
	}
	return "", nil
}

func (u Upgrade) replace(ctx context.Context, c *kube.Copy, w *watcher, old []corev1.Node) (string, error) {
	coming, zones := byZone(old)
	extra := u.Extra
	if extra == 0 {
		extra = max(2*zones, u.AtOnce)
	}
	add := func(n int) error {
		for ; n > 0 && len(coming) > 0; n-- {
			if _, err := c.Client.CoreV1().Nodes().Create(ctx, u.successor(coming[0]), metav1.CreateOptions{}); err != nil {
				return err
			}
			coming = coming[1:]
		}
		return nil
	}
	if err := add(extra); err != nil {
		return "", err
	}
	for _, n := range old {
		if err := cordon(ctx, c, n.Name); err != nil {
			return "", err
		}
	}
	if u.Stall > 0 {
		time.Sleep(u.Stall / speedUp)
		return "", nil
	}
	rand.Shuffle(len(old), func(i, j int) { old[i], old[j] = old[j], old[i] })
	for batch := range slices.Chunk(old, u.AtOnce) {
		blocked := make([]string, len(batch))
		errs := make([]error, len(batch))
		var wg sync.WaitGroup
		for i, n := range batch {
			wg.Go(func() { blocked[i], errs[i] = empty(ctx, c, w, n.Name, u.PodStart/speedUp) })
		}
		wg.Wait()
		if err := errors.Join(errs...); err != nil {
			return "", err
		}
		if i := slices.IndexFunc(blocked, func(s string) bool { return s != "" }); i >= 0 {
			return blocked[i], nil
		}
		time.Sleep(pause / speedUp)
		for _, n := range batch {
			if err := c.Client.CoreV1().Nodes().Delete(ctx, n.Name, metav1.DeleteOptions{}); err != nil {
				return "", err
			}
		}
		if err := add(len(batch)); err != nil {
			return "", err
		}
	}
	return "", nil
}

// empty evicts every Pod from a machine and respects disruption budgets.
func empty(ctx context.Context, c *kube.Copy, w *watcher, node string, podStart time.Duration) (string, error) {
	stuck := 2*podStart + 3*time.Second
	for {
		pods, err := w.pods.List(labels.Everything())
		if err != nil {
			return "", err
		}
		left, refusal := 0, ""
		for _, pod := range pods {
			owner := metav1.GetControllerOf(pod)
			if pod.Spec.NodeName != node || owner != nil && (owner.Kind == "DaemonSet" || owner.Kind == "Node") {
				continue
			}
			left++
			if pod.DeletionTimestamp != nil {
				continue
			}
			err := c.Client.PolicyV1().Evictions(pod.Namespace).Evict(ctx, &policyv1.Eviction{
				ObjectMeta: metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace},
			})
			switch {
			case apierrors.IsTooManyRequests(err):
				refusal = fmt.Sprintf("%s cannot be emptied: %s", node, cause(w.workload(pod), err))
			case err != nil && !apierrors.IsNotFound(err):
				return "", err
			}
		}
		if left == 0 {
			return "", nil
		}
		if refusal != "" && w.quietFor() > stuck {
			return refusal, nil
		}
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func cause(workload string, err error) string {
	var status apierrors.APIStatus
	if errors.As(err, &status) && status.Status().Details != nil {
		for _, c := range status.Status().Details.Causes {
			if c.Type == policyv1.DisruptionBudgetCause {
				return workload + ": " + c.Message
			}
		}
	}
	return workload + ": " + err.Error()
}

// byZone orders machines so that the first ones cover every zone.
func byZone(nodes []corev1.Node) ([]corev1.Node, int) {
	zones := map[string][]corev1.Node{}
	for _, n := range nodes {
		z := n.Labels[corev1.LabelTopologyZone]
		zones[z] = append(zones[z], n)
	}
	names := slices.Sorted(maps.Keys(zones))
	var out []corev1.Node
	for i := 0; len(out) < len(nodes); i++ {
		for _, z := range names {
			if i < len(zones[z]) {
				out = append(out, zones[z][i])
			}
		}
	}
	return out, len(zones)
}

func (u Upgrade) successor(old corev1.Node) *corev1.Node {
	name := old.Name + "-new"
	n := old.DeepCopy()
	n.ObjectMeta = metav1.ObjectMeta{Name: name, Labels: maps.Clone(old.Labels)}
	n.Labels[corev1.LabelHostname] = name
	n.Spec.Unschedulable = false
	n.Spec.Taints = slices.DeleteFunc(n.Spec.Taints, func(t corev1.Taint) bool { return t.Key == corev1.TaintNodeUnschedulable })
	for r, less := range map[corev1.ResourceName]resource.Quantity{corev1.ResourceCPU: u.ReserveCPU, corev1.ResourceMemory: u.ReserveMemory} {
		q := n.Status.Allocatable[r]
		q.Sub(less)
		n.Status.Allocatable[r] = q
	}
	return n
}
