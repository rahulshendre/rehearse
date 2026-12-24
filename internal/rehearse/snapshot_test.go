package rehearse

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"

	"github.com/rahulshendre/rehearse/internal/kube"
	"github.com/rahulshendre/rehearse/internal/snapshot"
)

// The second copy is made from a snapshot of the first one, saved to a file.
func TestSnapshotKeepsEveryPodInPlace(t *testing.T) {
	if testing.Short() {
		t.Skip("starts real Kubernetes processes")
	}
	t.Parallel()
	bin, err := kube.Binaries(t.Context(), os.Stderr)
	if err != nil {
		t.Skip(err)
	}
	objects, err := snapshot.Load("../../examples/shop.yaml")
	if err != nil {
		t.Fatal(err)
	}
	first, objects := startAndRead(t, bin, objects)
	file := filepath.Join(t.TempDir(), "cluster.json")
	if err := snapshot.Save(file, objects); err != nil {
		t.Fatal(err)
	}
	if objects, err = snapshot.Load(file); err != nil {
		t.Fatal(err)
	}
	second, _ := startAndRead(t, bin, objects)
	if len(first) != 21 || !maps.Equal(first, second) {
		t.Errorf("first copy has %d Pods:\n%v\nsecond copy has %d:\n%v", len(first), first, len(second), second)
	}
}

func startAndRead(t *testing.T, bin string, objects []snapshot.Object) (map[string]string, []snapshot.Object) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c, err := kube.Start(ctx, bin, objects, kube.Options{})
	if c != nil {
		defer c.Stop()
	}
	if err != nil {
		t.Fatal(err)
	}
	w, err := watch(ctx, c.Client)
	if err != nil {
		t.Fatal(err)
	}
	if moving := rest(ctx, c, w); moving != "" {
		t.Fatal(moving)
	}
	pods, err := c.Client.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	where := map[string]string{}
	for _, p := range pods.Items {
		where[p.Name+" "+string(p.UID)] = p.Spec.NodeName
	}
	client, err := dynamic.NewForConfig(c.Config)
	if err != nil {
		t.Fatal(err)
	}
	read, err := snapshot.Take(ctx, client)
	if err != nil {
		t.Fatal(err)
	}
	return where, read
}
