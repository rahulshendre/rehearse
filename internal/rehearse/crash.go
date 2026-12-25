package rehearse

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	"github.com/rahulshendre/rehearse/internal/kube"
)

// Crash makes machines go silent at the same moment, as in a power cut.
type Crash struct {
	Node string
	// Zone loses every machine of a zone, also the ones that a change added.
	Zone string
}

// How long a Pod needs to start in a copy that crashes.
const crashPodStart = 500 * time.Millisecond

// BeforeCrash is an upgrade that fits into a copy that crashes later.
func BeforeCrash(u Upgrade) Upgrade {
	u.PodStart = crashPodStart * speedUp
	return u
}

func (Crash) options() kube.Options {
	return kube.Options{PodStart: crashPodStart, FastCrash: true}
}

func (Crash) hits(w *watcher, node string) bool { return w.isDead(node) }

func (e Crash) happen(ctx context.Context, c *kube.Copy, w *watcher) (string, error) {
	list, err := c.Client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", err
	}
	var nodes []string
	for _, n := range list.Items {
		if n.Name == e.Node || e.Zone != "" && n.Labels[corev1.LabelTopologyZone] == e.Zone {
			nodes = append(nodes, n.Name)
		}
	}
	if len(nodes) == 0 {
		return "", errors.New("the copy does not have the machines to lose")
	}
	w.silence(nodes)
	// Nobody can confirm that a Pod on a dead machine has stopped, so
	// Kubernetes must keep it. KWOK v0.8.0 sometimes confirms it anyway: it
	// starts its Pod and Node controllers in random order, and Pods that come
	// first never check who owns the machine. The finalizer rules that out.
	hold := []byte(`{"metadata":{"finalizers":["rehearse.invalid/dead-machine"]}}`)
	pods, err := w.pods.List(labels.Everything())
	if err != nil {
		return "", err
	}
	for _, pod := range pods {
		if !w.isDead(pod.Spec.NodeName) {
			continue
		}
		if _, err := c.Client.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, types.StrategicMergePatchType, hold, metav1.PatchOptions{}); err != nil {
			return "", fmt.Errorf("hold %s: %w", pod.Name, err)
		}
	}
	// KWOK sends the heartbeat of a machine only while it holds the lease of
	// that machine. Another holder makes the machine silent.
	silence := fmt.Appendf(nil, `{"spec":{"holderIdentity":"dead","leaseDurationSeconds":1000000,"renewTime":%q}}`,
		time.Now().UTC().Format(metav1.RFC3339Micro))
	for _, n := range nodes {
		if _, err := c.Client.CoordinationV1().Leases("kube-node-lease").Patch(ctx, n, types.MergePatchType, silence, metav1.PatchOptions{}); err != nil {
			return "", fmt.Errorf("silence %s: %w", n, err)
		}
	}
	return "", nil
}
