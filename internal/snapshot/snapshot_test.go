package snapshot

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
)

const pod = `{"kind":"Pod","metadata":{"name":"a","uid":"u1","annotations":{"note":"hunter2"},
"finalizers":["example.com/x","batch.kubernetes.io/job-tracking"]},
"spec":{"nodeName":"n1","priority":7,"imagePullSecrets":[{"name":"hunter2"}],
"containers":[{"name":"c","image":"hunter2/app","command":["hunter2"],"env":[{"name":"P","value":"hunter2"}],
"resources":{"requests":{"cpu":"1"}},"volumeMounts":[{"name":"s","mountPath":"/s"}]}],
"volumes":[{"name":"s","secret":{"secretName":"hunter2"}},{"name":"d","persistentVolumeClaim":{"claimName":"data"}}]},
"status":{"phase":"Running","podIP":"10.1.1.1"}}`

func parse(t *testing.T, text string) Object {
	t.Helper()
	var o Object
	if err := json.Unmarshal([]byte(text), &o); err != nil {
		t.Fatal(err)
	}
	return o
}

func TestCleanRemovesPrivateFields(t *testing.T) {
	template := `{"kind":"StatefulSet","metadata":{"name":"a"},"spec":{"template":` + pod + `}}`
	for _, text := range []string{pod, template} {
		o := parse(t, text)
		if !Clean(o) {
			t.Fatal("object was dropped")
		}
		out, _ := json.Marshal(o)
		if strings.Contains(string(out), "hunter2") {
			t.Errorf("private value is still there: %s", out)
		}
	}
}

func TestCleanKeepsWhatDecidesPlacement(t *testing.T) {
	o := parse(t, pod)
	Clean(o)
	out, _ := json.Marshal(o)
	for _, want := range []string{`"uid":"u1"`, `"nodeName":"n1"`, `"priority":7`, `"cpu":"1"`, `"claimName":"data"`, `"phase":"Running"`, "job-tracking"} {
		if !strings.Contains(string(out), want) {
			t.Errorf("%s is missing from %s", want, out)
		}
	}
}

func TestCleanStopsRestartsInTheCopy(t *testing.T) {
	o := parse(t, `{"kind":"DaemonSet","metadata":{"name":"a"},"spec":{"updateStrategy":{"type":"RollingUpdate"},"template":{"spec":{}}}}`)
	Clean(o)
	if got := child(o.Spec(), "updateStrategy")["type"]; got != "OnDelete" {
		t.Errorf("update strategy is %v", got)
	}
}

func TestSaveAndLoad(t *testing.T) {
	file := filepath.Join(t.TempDir(), "c.json")
	if err := Save(file, []Object{parse(t, pod)}); err != nil {
		t.Fatal(err)
	}
	got, err := Load(file)
	if err != nil || len(got) != 1 || got[0].Name() != "a" {
		t.Fatalf("got %v, %v", got, err)
	}
}
