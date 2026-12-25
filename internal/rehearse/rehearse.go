// Package rehearse breaks copies of a cluster and reports what each workload
// went through.
package rehearse

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"

	"github.com/rahulshendre/rehearse/internal/kube"
	"github.com/rahulshendre/rehearse/internal/snapshot"
)

// Waiting times inside a copy are this much shorter than in a real cluster.
const speedUp = 20

const (
	quiet = 1500 * time.Millisecond
	limit = 60 * time.Second
	// Kubernetes needs about nine seconds to give up on a silent machine. After
	// this long without any change, nothing more will happen.
	still = 15 * time.Second
)

// Event is something that can happen to a cluster.
type Event interface {
	options() kube.Options
	// happen makes the event take place in one copy. It returns a reason when
	// the event itself could not finish.
	happen(ctx context.Context, c *kube.Copy, w *watcher) (blocked string, err error)
	// hits reports, after the event, whether it took this machine away.
	hits(w *watcher, node string) bool
}

// apply merges a partial object into the one that exists, or creates it.
func apply(ctx context.Context, client dynamic.Interface, o snapshot.Object) error {
	kind, ok := snapshot.KindOf(o.Kind())
	if !ok {
		return fmt.Errorf("cannot change a %s", o.Kind())
	}
	var target dynamic.ResourceInterface = client.Resource(kind.Resource)
	if kind.Namespaced {
		target = client.Resource(kind.Resource).Namespace(cmp.Or(o.Namespace(), "default"))
	}
	patch, err := json.Marshal(o)
	if err != nil {
		return err
	}
	_, err = target.Patch(ctx, o.Name(), types.StrategicMergePatchType, patch, metav1.PatchOptions{})
	if apierrors.IsNotFound(err) {
		_, err = target.Create(ctx, &unstructured.Unstructured{Object: o}, metav1.CreateOptions{})
	}
	if err != nil {
		return fmt.Errorf("change %s %s: %w", o.Kind(), o.Name(), err)
	}
	return nil
}

// Runner gives every run its own copy and limits how many exist at once.
type Runner struct {
	Bin   string
	Log   io.Writer
	Slots chan struct{}
	// Alongside is a program that runs next to every copy.
	Alongside []string
	// First happens in every copy before the event. What it does to the
	// workloads does not count.
	First Event
}

// Repeat runs an event on several fresh copies. Each copy rolls out the changes
// and places new Pods by itself, so a lucky placement cannot pass for a fix.
func (r Runner) Repeat(ctx context.Context, name string, objects, changes []snapshot.Object, event Event, runs int) []Run {
	out := make([]Run, runs)
	var wg sync.WaitGroup
	for i := range out {
		wg.Go(func() {
			r.Slots <- struct{}{}
			defer func() { <-r.Slots }()
			began := time.Now()
			run, err := r.once(ctx, objects, changes, event)
			if err != nil {
				run = Run{Unknown: err.Error()}
			}
			out[i] = run
			fmt.Fprintf(r.Log, "%s: copy %d of %d done after %.0f s\n", name, i+1, runs, time.Since(began).Seconds())
		})
	}
	wg.Wait()
	return out
}

func (r Runner) once(ctx context.Context, objects, changes []snapshot.Object, event Event) (Run, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	opts := event.options()
	opts.Alongside = r.Alongside
	if opts.FastCrash {
		objects, changes = impatient(objects), impatient(changes)
	}
	c, err := kube.Start(ctx, r.Bin, objects, opts)
	if c != nil {
		defer c.Stop()
	}
	if err != nil {
		return Run{}, err
	}
	w, err := watch(ctx, c.Client)
	if err != nil {
		return Run{}, err
	}
	if moving := rest(ctx, c, w); moving != "" {
		return Run{Unknown: "the copy never came to rest before the test: " + moving}, nil
	}
	if len(changes) > 0 {
		client, err := dynamic.NewForConfig(c.Config)
		if err != nil {
			return Run{}, err
		}
		for _, o := range changes {
			if err := apply(ctx, client, o); err != nil {
				return Run{}, err
			}
		}
		if moving := rest(ctx, c, w); moving != "" {
			if reason := w.refusal(); reason != "" {
				return Run{Stuck: reason}, nil
			}
			return Run{Unknown: "the copy never came to rest after the change: " + moving}, nil
		}
	}
	if r.First != nil {
		blocked, err := r.First.happen(ctx, c, w)
		if err != nil {
			return Run{}, err
		}
		if blocked != "" {
			return Run{Unknown: "what comes before the test did not finish: " + blocked}, nil
		}
		if moving := rest(ctx, c, w); moving != "" {
			return Run{Unknown: "the copy never came to rest before the test: " + moving}, nil
		}
	}
	w.begin()
	short := w.short()
	before := w.homes()
	blocked, err := event.happen(ctx, c, w)
	if err != nil {
		return Run{}, err
	}
	if moving := rest(ctx, c, w); moving != "" {
		return Run{Unknown: "the copy never came to rest after the test: " + moving}, nil
	}
	if wrong, err := wrongMachines(ctx, c, w); err != nil || wrong != "" {
		return Run{Unknown: wrong}, err
	}

	run := Run{Blocked: blocked, Short: short}
	why := explain(ctx, c, w)
	after := w.homes()
	for _, name := range slices.Sorted(maps.Keys(before)) {
		if name == "" {
			continue
		}
		e := Effect{Workload: name, Before: before[name].pods}
		var lowest int
		e.Ready, lowest = w.count(name)
		e.Result = judge(e.Before, lowest, e.Ready)
		e.Elsewhere = e.Result != Fine
		for node := range before[name].nodes {
			e.Elsewhere = e.Elsewhere && !event.hits(w, node)
		}
		if e.Result != Fine {
			e.Why = why(name, e)
		}
		e.Crowded = e.Ready > 1 && len(after[name].nodes) == 1 && len(before[name].nodes) > 1
		run.Effects = append(run.Effects, e)
	}
	return run, nil
}

// rest waits until the copy has nothing left to do. It returns what was still
// moving when time ran out.
func rest(ctx context.Context, c *kube.Copy, w *watcher) string {
	deadline := time.Now().Add(limit)
	for {
		if broken := c.Broken(); broken != "" {
			return broken
		}
		moving := w.settled(quiet)
		if moving == "" {
			return ""
		}
		if ctx.Err() != nil {
			return ctx.Err().Error()
		}
		if time.Now().After(deadline) || w.quietFor() > still {
			return moving
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// short lists workloads that have fewer ready Pods than they ask for.
func (w *watcher) short() []string {
	var out []string
	add := func(name string, want int) {
		if ready, _ := w.count(name); ready < want {
			out = append(out, fmt.Sprintf("%s has %d of %d Pods", name, ready, want))
		}
	}
	deploys, _ := w.deploys.List(labels.Everything())
	for _, d := range deploys {
		add(id("Deployment", d.Namespace, d.Name), want(d.Spec.Replicas))
	}
	sets, _ := w.sets.List(labels.Everything())
	for _, s := range sets {
		add(id("StatefulSet", s.Namespace, s.Name), want(s.Spec.Replicas))
	}
	slices.Sort(out)
	return out
}

// refusal returns why the scheduler cannot place a Pod, if there is one.
func (w *watcher) refusal() string {
	pods, _ := w.pods.List(labels.Everything())
	for _, pod := range pods {
		for _, c := range pod.Status.Conditions {
			if pod.Spec.NodeName == "" && c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse {
				return w.workload(pod) + ": " + brief(c.Message)
			}
		}
	}
	return ""
}

type home struct {
	pods  int
	nodes map[string]bool
}

// homes lists the ready Pods of each workload and the machines they use.
func (w *watcher) homes() map[string]home {
	pods, _ := w.pods.List(labels.Everything())
	out := map[string]home{}
	for _, pod := range pods {
		if !isReady(pod) || w.isDead(pod.Spec.NodeName) {
			continue
		}
		name := w.workload(pod)
		h := out[name]
		if h.nodes == nil {
			h.nodes = map[string]bool{}
		}
		h.pods++
		h.nodes[pod.Spec.NodeName] = true
		out[name] = h
	}
	return out
}

// wrongMachines checks that exactly the machines that should be dead are dead.
func wrongMachines(ctx context.Context, c *kube.Copy, w *watcher) (string, error) {
	nodes, err := c.Client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", err
	}
	for _, n := range nodes.Items {
		for _, cond := range n.Status.Conditions {
			if cond.Type != corev1.NodeReady {
				continue
			}
			alive, dead := cond.Status == corev1.ConditionTrue, w.isDead(n.Name)
			if alive && dead {
				return n.Name + " should be dead and still answers", nil
			}
			if !alive && !dead {
				return n.Name + " stopped answering without being told to, this computer is too busy", nil
			}
		}
	}
	return "", nil
}

// explain collects Kubernetes' own reasons and returns a function that picks
// the one that fits a workload.
func explain(ctx context.Context, c *kube.Copy, w *watcher) func(string, Effect) string {
	pods, _ := w.pods.List(labels.Everything())
	refused, waiting := map[string]string{}, map[string]string{}
	for _, pod := range pods {
		name := w.workload(pod)
		if pod.Spec.NodeName == "" {
			for _, cond := range pod.Status.Conditions {
				if cond.Type == corev1.PodScheduled {
					refused[name] = cond.Message
				}
			}
		}
		if owner := metav1.GetControllerOf(pod); w.isDead(pod.Spec.NodeName) && owner != nil && owner.Kind == "StatefulSet" {
			waiting[name] = pod.Name
		}
	}
	pushed := map[string]bool{}
	events, err := c.Client.EventsV1().Events("").List(ctx, metav1.ListOptions{
		FieldSelector: fields.OneTermEqualSelector("reason", "Preempted").String(),
	})
	if err == nil {
		for _, e := range events.Items {
			pushed[e.Regarding.Namespace+"/"+e.Regarding.Name] = true
		}
	}
	return func(name string, e Effect) string {
		var parts []string
		if e.Elsewhere {
			parts = append(parts, "none of its Pods ran there")
		}
		_, path, _ := strings.Cut(name, " ")
		for pod := range pushed {
			// Pod names start with the name of their workload.
			if strings.HasPrefix(pod, path+"-") {
				parts = append(parts, "pushed out by a Pod with higher priority")
				break
			}
		}
		switch {
		case e.Result == Interrupted && e.Before == 1:
			parts = append(parts, "its only Pod had to move")
		case e.Result == Interrupted:
			parts = append(parts, fmt.Sprintf("all %d Pods were gone at the same moment", e.Before))
		case waiting[name] != "":
			parts = append(parts, "Kubernetes does not replace "+waiting[name]+" while the dead machine is still listed")
		case refused[name] != "":
			parts = append(parts, brief(refused[name]))
		case strings.HasPrefix(name, "Pod "):
			parts = append(parts, "nothing recreates a Pod without a controller")
		}
		return strings.Join(parts, "; ")
	}
}

// brief drops the second half of a scheduler message, which explains why
// pushing other Pods out would not help either.
func brief(message string) string {
	first, _, _ := strings.Cut(message, " preemption: ")
	first, _, _ = strings.Cut(first, " no new claims to deallocate")
	return strings.TrimRight(strings.TrimSpace(first), ".,")
}

// impatient shortens how long Pods wait for a silent machine, which is five
// minutes in a normal cluster.
func impatient(objects []snapshot.Object) []snapshot.Object {
	out := make([]snapshot.Object, len(objects))
	for i, o := range objects {
		out[i] = shorten(map[string]any(o)).(map[string]any)
	}
	return out
}

func shorten(v any) any {
	switch v := v.(type) {
	case []any:
		out := make([]any, len(v))
		for i := range v {
			out[i] = shorten(v[i])
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, item := range v {
			out[k] = shorten(item)
		}
		if _, limited := out["tolerationSeconds"]; limited {
			if key := out["key"]; key == corev1.TaintNodeUnreachable || key == corev1.TaintNodeNotReady {
				out["tolerationSeconds"] = 3
			}
		}
		return out
	}
	return v
}
