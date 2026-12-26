package rehearse

import (
	"context"
	"fmt"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	appslisters "k8s.io/client-go/listers/apps/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
)

// watcher follows every Pod and remembers the worst moment of each workload.
type watcher struct {
	pods     corelisters.PodLister
	replicas appslisters.ReplicaSetLister
	deploys  appslisters.DeploymentLister
	sets     appslisters.StatefulSetLister

	mu      sync.Mutex
	dead    map[string]bool
	ready   map[string]map[string]bool // workload, then Pod key
	lowest  map[string]int
	changed time.Time
}

func watch(ctx context.Context, client kubernetes.Interface) (*watcher, error) {
	f := informers.NewSharedInformerFactory(client, 0)
	// Pod events need the ReplicaSets to find their workload, so those are
	// read first.
	replicas := f.Apps().V1().ReplicaSets().Lister()
	f.Start(ctx.Done())
	f.WaitForCacheSync(ctx.Done())
	w := &watcher{
		pods:     f.Core().V1().Pods().Lister(),
		replicas: replicas,
		deploys:  f.Apps().V1().Deployments().Lister(),
		sets:     f.Apps().V1().StatefulSets().Lister(),
		dead:     map[string]bool{},
		ready:    map[string]map[string]bool{},
		lowest:   map[string]int{},
		changed:  time.Now(),
	}
	if _, err := f.Core().V1().Pods().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(o any) { w.see(o.(*corev1.Pod), false) },
		UpdateFunc: func(_, o any) { w.see(o.(*corev1.Pod), false) },
		DeleteFunc: func(o any) {
			if gone, ok := o.(cache.DeletedFinalStateUnknown); ok {
				o = gone.Obj
			}
			w.see(o.(*corev1.Pod), true)
		},
	}); err != nil {
		return nil, err
	}
	f.Start(ctx.Done())
	f.WaitForCacheSync(ctx.Done())
	return w, ctx.Err()
}

func (w *watcher) see(pod *corev1.Pod, gone bool) {
	name := w.workload(pod)
	key := pod.Namespace + "/" + pod.Name + "/" + string(pod.UID)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.changed = time.Now()
	if w.ready[name] == nil {
		w.ready[name] = map[string]bool{}
	}
	if !gone && isReady(pod) && !w.dead[pod.Spec.NodeName] {
		w.ready[name][key] = true
		return
	}
	delete(w.ready[name], key)
	w.note(name)
}

func (w *watcher) note(name string) {
	if low, ok := w.lowest[name]; ok && len(w.ready[name]) < low {
		w.lowest[name] = len(w.ready[name])
	}
}

// begin forgets the past, so that only what happens next counts.
func (w *watcher) begin() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for name, pods := range w.ready {
		w.lowest[name] = len(pods)
	}
	w.changed = time.Now()
}

// silence stops counting every Pod on a dead machine. Kubernetes still calls
// them ready until it notices.
func (w *watcher) silence(nodes []string) {
	pods, _ := w.pods.List(labels.Everything())
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, n := range nodes {
		w.dead[n] = true
	}
	for _, pod := range pods {
		if w.dead[pod.Spec.NodeName] {
			name := w.workload(pod)
			delete(w.ready[name], pod.Namespace+"/"+pod.Name+"/"+string(pod.UID))
			w.note(name)
		}
	}
	w.changed = time.Now()
}

func (w *watcher) isDead(node string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.dead[node]
}

func (w *watcher) quietFor() time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	return time.Since(w.changed)
}

func (w *watcher) count(name string) (ready, lowest int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.ready[name]), w.lowest[name]
}

// workload names what a Pod belongs to, or "" for Pods that nothing here
// judges, such as those of a DaemonSet or a Job.
func (w *watcher) workload(pod *corev1.Pod) string {
	owner := metav1.GetControllerOf(pod)
	switch {
	case owner == nil:
		return id("Pod", pod.Namespace, pod.Name)
	case owner.Kind == "StatefulSet":
		return id("StatefulSet", pod.Namespace, owner.Name)
	case owner.Kind == "ReplicaSet":
		if rs, err := w.replicas.ReplicaSets(pod.Namespace).Get(owner.Name); err == nil {
			if parent := metav1.GetControllerOf(rs); parent != nil {
				return id(parent.Kind, pod.Namespace, parent.Name)
			}
		}
		return id("ReplicaSet", pod.Namespace, owner.Name)
	}
	return ""
}

func id(kind, namespace, name string) string { return kind + " " + namespace + "/" + name }

func isReady(pod *corev1.Pod) bool {
	if pod.DeletionTimestamp != nil {
		return false
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// settled explains what is still moving, or returns "" when Kubernetes has
// nothing left to do. Silence alone is no proof: a dead machine is also quiet
// before Kubernetes notices it.
func (w *watcher) settled(quiet time.Duration) string {
	pods, _ := w.pods.List(labels.Everything())
	owned := map[string]int{}
	for _, pod := range pods {
		name := w.workload(pod)
		where := pod.Spec.NodeName
		switch {
		case w.isDead(where):
			if pod.DeletionTimestamp == nil && !staysForever(pod) {
				return name + " still has a Pod on a dead machine"
			}
			// A StatefulSet waits for this Pod, so it still counts as present.
			if owner := metav1.GetControllerOf(pod); owner != nil && owner.Kind == "StatefulSet" {
				owned[name]++
			}
			continue
		case pod.DeletionTimestamp != nil:
			return name + " has a Pod that is still stopping"
		case where == "" && !wasRefused(pod):
			return name + " has a Pod the scheduler has not looked at"
		// A copy makes a Pod run and be ready in one step. One that runs and is
		// not ready was like that in the real cluster, and stays like that.
		case where != "" && pod.Status.Phase == corev1.PodPending:
			return name + " has a Pod that is still starting"
		}
		owned[name]++
	}
	deploys, _ := w.deploys.List(labels.Everything())
	for _, d := range deploys {
		name := id("Deployment", d.Namespace, d.Name)
		if d.Status.ObservedGeneration < d.Generation || owned[name] != want(d.Spec.Replicas) {
			return fmt.Sprintf("%s has %d of %d Pods", name, owned[name], want(d.Spec.Replicas))
		}
	}
	sets, _ := w.sets.List(labels.Everything())
	for _, s := range sets {
		name := id("StatefulSet", s.Namespace, s.Name)
		// An ordered StatefulSet stops at the first Pod that cannot start.
		if s.Status.ObservedGeneration < s.Generation || owned[name] != want(s.Spec.Replicas) && !w.stuckInOrder(s, pods) {
			return fmt.Sprintf("%s has %d of %d Pods", name, owned[name], want(s.Spec.Replicas))
		}
	}
	if w.quietFor() < quiet {
		return "Pods are still changing"
	}
	return ""
}

func (w *watcher) stuckInOrder(s *appsv1.StatefulSet, pods []*corev1.Pod) bool {
	if s.Spec.PodManagementPolicy == appsv1.ParallelPodManagement {
		return false
	}
	for _, pod := range pods {
		if w.workload(pod) == id("StatefulSet", s.Namespace, s.Name) && !isReady(pod) {
			return true
		}
	}
	return false
}

func want(replicas *int32) int {
	if replicas == nil {
		return 1
	}
	return int(*replicas)
}

func wasRefused(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse {
			// A Pod that just pushed others out waits for their room.
			return pod.Status.NominatedNodeName == ""
		}
	}
	return false
}

// staysForever reports whether a Pod is allowed to stay on a machine that no
// longer answers, as Pods of a DaemonSet are.
func staysForever(pod *corev1.Pod) bool {
	taint := corev1.Taint{Key: corev1.TaintNodeUnreachable, Effect: corev1.TaintEffectNoExecute}
	for _, t := range pod.Spec.Tolerations {
		covers := t.Key == taint.Key || t.Key == "" && t.Operator == corev1.TolerationOpExists
		if covers && t.TolerationSeconds == nil && (t.Effect == "" || t.Effect == taint.Effect) {
			return true
		}
	}
	return false
}
