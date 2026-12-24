package rehearse

import (
	"context"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/rahulshendre/rehearse/internal/kube"
)

// Drain empties one machine, as `kubectl drain` does before maintenance.
type Drain struct {
	Node     string
	PodStart time.Duration
}

func (d Drain) options() kube.Options { return kube.Options{PodStart: d.PodStart / speedUp} }

func (d Drain) hits(_ *watcher, node string) bool { return node == d.Node }

func (d Drain) happen(ctx context.Context, c *kube.Copy, w *watcher) (string, error) {
	if err := cordon(ctx, c, d.Node); err != nil {
		return "", err
	}
	return empty(ctx, c, w, d.Node, d.PodStart/speedUp)
}

func cordon(ctx context.Context, c *kube.Copy, node string) error {
	_, err := c.Client.CoreV1().Nodes().Patch(ctx, node, types.MergePatchType, []byte(`{"spec":{"unschedulable":true}}`), metav1.PatchOptions{})
	return err
}
