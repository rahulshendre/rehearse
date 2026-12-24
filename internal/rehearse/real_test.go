package rehearse

import (
	"os"
	"testing"

	"github.com/rahulshendre/rehearse/internal/kube"
	"github.com/rahulshendre/rehearse/internal/snapshot"
)

// Set REHEARSE_SNAPSHOT to a snapshot of a real cluster to check that a copy
// of it is at rest from the start: same Pods, same machines, nothing restarted.
func TestCopyOfRealClusterIsCalm(t *testing.T) {
	file := os.Getenv("REHEARSE_SNAPSHOT")
	if file == "" {
		t.Skip("REHEARSE_SNAPSHOT is not set")
	}
	bin, err := kube.Binaries(t.Context(), os.Stderr)
	if err != nil {
		t.Fatal(err)
	}
	objects, err := snapshot.Load(file)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{}
	for _, o := range objects {
		if o.Kind() == "Pod" {
			node, _ := o.Spec()["nodeName"].(string)
			uid, _ := o.Meta()["uid"].(string)
			want[o.Name()+" "+uid] = node
		}
	}
	got, _ := startAndRead(t, bin, objects)
	for pod, node := range want {
		if got[pod] != node {
			t.Errorf("%s was on %s and is now on %q", pod, node, got[pod])
		}
	}
	for pod, node := range got {
		if _, ok := want[pod]; !ok {
			t.Errorf("%s is new, on %q", pod, node)
		}
	}
	t.Logf("compared %d Pods", len(want))
}
