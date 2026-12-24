// Package snapshot reads a cluster and keeps only what decides where Pods run.
package snapshot

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/uuid"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/dynamic"
	"sigs.k8s.io/yaml"
)

// Object is one Kubernetes object as plain JSON.
type Object map[string]any

func (o Object) Kind() string { s, _ := o["kind"].(string); return s }
func (o Object) Meta() Object { return child(o, "metadata") }
func (o Object) Spec() Object { return child(o, "spec") }
func (o Object) Name() string { s, _ := o.Meta()["name"].(string); return s }
func (o Object) Namespace() string {
	s, _ := o.Meta()["namespace"].(string)
	return s
}

func child(o Object, key string) Object {
	switch m := o[key].(type) {
	case map[string]any:
		return m
	case Object:
		return m
	}
	return nil
}

// Kind is a type of object that a copy needs.
type Kind struct {
	Name     string
	Resource schema.GroupVersionResource
	// Store is the folder under /registry in etcd.
	Store      string
	Namespaced bool
}

func kind(name, group, version, resource, store string) Kind {
	k := Kind{Name: name, Resource: schema.GroupVersionResource{Group: group, Version: version, Resource: resource}, Store: store}
	switch name {
	case "Namespace", "Node", "PersistentVolume", "StorageClass", "PriorityClass":
	default:
		k.Namespaced = true
	}
	return k
}

// Kinds lists everything the tool reads. Secrets, ConfigMaps and events are
// left out on purpose.
var Kinds = []Kind{
	kind("Namespace", "", "v1", "namespaces", "namespaces"),
	kind("Node", "", "v1", "nodes", "minions"),
	kind("PersistentVolume", "", "v1", "persistentvolumes", "persistentvolumes"),
	kind("PersistentVolumeClaim", "", "v1", "persistentvolumeclaims", "persistentvolumeclaims"),
	kind("StorageClass", "storage.k8s.io", "v1", "storageclasses", "storageclasses"),
	kind("PriorityClass", "scheduling.k8s.io", "v1", "priorityclasses", "priorityclasses"),
	kind("ResourceQuota", "", "v1", "resourcequotas", "resourcequotas"),
	kind("LimitRange", "", "v1", "limitranges", "limitranges"),
	kind("PodDisruptionBudget", "policy", "v1", "poddisruptionbudgets", "poddisruptionbudgets"),
	kind("Service", "", "v1", "services", "services/specs"),
	kind("Deployment", "apps", "v1", "deployments", "deployments"),
	kind("StatefulSet", "apps", "v1", "statefulsets", "statefulsets"),
	kind("DaemonSet", "apps", "v1", "daemonsets", "daemonsets"),
	kind("ReplicaSet", "apps", "v1", "replicasets", "replicasets"),
	kind("Job", "batch", "v1", "jobs", "jobs"),
	kind("Pod", "", "v1", "pods", "pods"),
}

// KindOf finds a kind by name.
func KindOf(name string) (Kind, bool) {
	i := slices.IndexFunc(Kinds, func(k Kind) bool { return k.Name == name })
	if i < 0 {
		return Kind{}, false
	}
	return Kinds[i], true
}

// Take reads a cluster with list calls only.
func Take(ctx context.Context, client dynamic.Interface) ([]Object, error) {
	var out []Object
	for _, k := range Kinds {
		opts := metav1.ListOptions{Limit: 500}
		for {
			list, err := client.Resource(k.Resource).List(ctx, opts)
			if apierrors.IsForbidden(err) {
				return nil, fmt.Errorf("no permission to list %s: %w", k.Resource.Resource, err)
			}
			if err != nil {
				return nil, fmt.Errorf("list %s: %w", k.Resource.Resource, err)
			}
			for _, item := range list.Items {
				o := Object(item.Object)
				o["kind"], o["apiVersion"] = k.Name, k.Resource.GroupVersion().String()
				if Clean(o) {
					out = append(out, o)
				}
			}
			if opts.Continue = list.GetContinue(); opts.Continue == "" {
				break
			}
		}
	}
	return out, nil
}

// Load reads a file made by Take, by `kubectl get ... -o json`, or written by
// hand as YAML.
func Load(file string) ([]Object, error) {
	all, err := Read(file)
	if err != nil {
		return nil, err
	}
	var out []Object
	for _, o := range all {
		if _, known := KindOf(o.Kind()); known && Clean(o) {
			identify(o)
			out = append(out, o)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s has no objects this tool understands", file)
	}
	return out, nil
}

// Read returns the objects of a file as they are.
func Read(file string) ([]Object, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	var all []Object
	reader := utilyaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(data)))
	for {
		doc, err := reader.Read()
		if err == io.EOF {
			return all, nil
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
		var o Object
		if err := yaml.Unmarshal(doc, &o); err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
		items, isList := o["items"].([]any)
		if !isList {
			all = append(all, o)
		}
		for _, item := range items {
			if m, ok := item.(map[string]any); ok {
				all = append(all, m)
			}
		}
	}
}

// identify gives handwritten objects what an API server adds on creation.
func identify(o Object) {
	meta := o.Meta()
	if meta["uid"] == nil {
		meta["uid"] = string(uuid.NewUUID())
	}
	if meta["creationTimestamp"] == nil {
		meta["creationTimestamp"] = time.Now().UTC().Format(time.RFC3339)
	}
	if k, _ := KindOf(o.Kind()); k.Namespaced && o.Namespace() == "" {
		meta["namespace"] = "default"
	}
	if o.Kind() == "Pod" && child(o, "status")["phase"] == nil {
		o["status"] = map[string]any{"phase": "Pending"}
	}
	if spec := o.Spec(); o.Kind() == "Service" && spec["ipFamilies"] == nil {
		spec["ipFamilies"], spec["ipFamilyPolicy"] = []any{"IPv4"}, "SingleStack"
	}
}

// Save writes objects to a file that only the current user can read.
func Save(file string, objects []Object) error {
	data, err := json.MarshalIndent(map[string]any{"apiVersion": "v1", "kind": "List", "items": objects}, "", " ")
	if err != nil {
		return err
	}
	return os.WriteFile(file, data, 0o600)
}

// Annotations that controllers read. All others are dropped, because people
// store anything in them.
var keptAnnotations = []string{"deployment.kubernetes.io/", "pv.kubernetes.io/", "volume.kubernetes.io/"}

// Clean removes private and irrelevant fields in place. It returns false for
// objects that every new cluster creates by itself.
func Clean(o Object) bool {
	name := o.Name()
	if o.Kind() == "Service" && name == "kubernetes" && o.Namespace() == "default" {
		return false
	}
	if o.Kind() == "PriorityClass" && strings.HasPrefix(name, "system-") {
		return false
	}
	meta := o.Meta()
	for _, key := range []string{"managedFields", "resourceVersion", "selfLink", "generateName"} {
		delete(meta, key)
	}
	cleanAnnotations(meta)

	spec := o.Spec()
	switch o.Kind() {
	case "Node":
		delete(spec, "providerID")
		status := child(o, "status")
		for key := range status {
			if key != "allocatable" && key != "capacity" && key != "conditions" && key != "nodeInfo" {
				delete(status, key)
			}
		}
	case "Pod":
		cleanFinalizers(meta)
		cleanPod(spec)
		status := child(o, "status")
		for key := range status {
			if key != "phase" && key != "conditions" && key != "startTime" && key != "qosClass" {
				delete(status, key)
			}
		}
	case "Deployment", "ReplicaSet", "StatefulSet", "DaemonSet", "Job":
		template := child(spec, "template")
		cleanAnnotations(child(template, "metadata"))
		cleanPod(child(template, "spec"))
		// The cleaned template no longer matches the revision recorded in the
		// real cluster. Without this, every Pod would restart in the copy.
		if o.Kind() == "StatefulSet" || o.Kind() == "DaemonSet" {
			spec["updateStrategy"] = map[string]any{"type": "OnDelete"}
		}
	}
	return true
}

func cleanAnnotations(meta Object) {
	all := child(meta, "annotations")
	for key := range all {
		if !slices.ContainsFunc(keptAnnotations, func(p string) bool { return strings.HasPrefix(key, p) }) {
			delete(all, key)
		}
	}
	if len(all) == 0 {
		delete(meta, "annotations")
	}
}

// A finalizer of a controller that is not in the copy would keep a Pod alive
// for ever.
func cleanFinalizers(meta Object) {
	list, _ := meta["finalizers"].([]any)
	list = slices.DeleteFunc(list, func(f any) bool { return f != "batch.kubernetes.io/job-tracking" })
	if len(list) == 0 {
		delete(meta, "finalizers")
		return
	}
	meta["finalizers"] = list
}

func cleanPod(spec Object) {
	if spec == nil {
		return
	}
	for _, key := range []string{"imagePullSecrets", "serviceAccount", "serviceAccountName", "hostAliases", "securityContext", "ephemeralContainers"} {
		delete(spec, key)
	}
	for _, key := range []string{"containers", "initContainers"} {
		list, _ := spec[key].([]any)
		for i, c := range list {
			full, _ := c.(map[string]any)
			small := map[string]any{"image": "stripped"}
			for _, field := range []string{"name", "resources", "ports", "restartPolicy"} {
				if v, ok := full[field]; ok {
					small[field] = v
				}
			}
			list[i] = small
		}
	}
	volumes, _ := spec["volumes"].([]any)
	volumes = slices.DeleteFunc(volumes, func(v any) bool {
		m, _ := v.(map[string]any)
		return m["persistentVolumeClaim"] == nil
	})
	if len(volumes) == 0 {
		delete(spec, "volumes")
		return
	}
	spec["volumes"] = volumes
}
