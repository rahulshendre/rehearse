// Package kube runs a private copy of Kubernetes with fake machines.
package kube

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/rahulshendre/rehearse/internal/snapshot"
)

//go:embed stages.yaml
var stages string

// Copy is one running Kubernetes. It listens on 127.0.0.1 only.
type Copy struct {
	Client kubernetes.Interface
	Config *rest.Config

	dir    string
	bin    string
	etcd   string
	server string
	token  string
	procs  []*process
}

type process struct {
	name string
	cmd  *exec.Cmd
	done chan struct{}
}

// controllers are the ones that decide which Pods exist and where. The rest
// would only cost time, or act on things that are not in the copy. Without the
// garbage collector, Pods survive whose owner is of a kind that is not copied.
var controllers = []string{
	"deployment-controller", "replicaset-controller", "statefulset-controller", "daemonset-controller", "job-controller",
	"disruption-controller", "node-lifecycle-controller", "taint-eviction-controller", "pod-garbage-collector-controller",
	"persistentvolume-binder-controller", "resourcequota-controller",
}

// Options change how a copy behaves.
type Options struct {
	// PodStart is how long a new Pod needs before it is ready.
	PodStart time.Duration
	// FastCrash makes Kubernetes notice a silent machine after 5 seconds
	// instead of 50, and give up on it after 3 seconds instead of 300.
	FastCrash bool
	// Alongside is a program with its arguments that runs next to the copy, such
	// as a controller of your cluster. KUBECONFIG leads it to the copy.
	Alongside []string
}

// Start brings up a store and an API server, writes the objects, and then
// starts the scheduler, the controllers and the fake machines. Call Stop even
// when Start fails.
func Start(ctx context.Context, bin string, objects []snapshot.Object, opts Options) (*Copy, error) {
	dir, err := os.MkdirTemp("", "rehearse-")
	if err != nil {
		return nil, err
	}
	c := &Copy{dir: dir, bin: bin, token: rand.Text()}
	if err := c.startStore(ctx, opts); err != nil {
		return c, err
	}
	if err := c.write(ctx, objects); err != nil {
		return c, err
	}
	if err := c.startControllers(opts); err != nil {
		return c, err
	}
	if len(opts.Alongside) > 0 {
		cmd := exec.Command(opts.Alongside[0], opts.Alongside[1:]...)
		cmd.Env = append(os.Environ(), "KUBECONFIG="+c.file("kubeconfig"))
		return c, c.start("alongside", cmd)
	}
	return c, nil
}

// Stop ends every process and deletes the files of the copy.
func (c *Copy) Stop() {
	for _, p := range slices.Backward(c.procs) {
		p.cmd.Process.Kill()
		<-p.done
	}
	os.RemoveAll(c.dir)
}

// Broken returns the end of the log of a program that stopped by itself, or ""
// when all of them still run.
func (c *Copy) Broken() string {
	for _, p := range c.procs {
		select {
		case <-p.done:
			return p.name + " stopped by itself:\n" + c.tail(p.name)
		default:
		}
	}
	return ""
}

func (c *Copy) startStore(ctx context.Context, opts Options) error {
	ports, err := freePorts(3)
	if err != nil {
		return err
	}
	c.etcd = "http://127.0.0.1:" + ports[0]
	peer := "http://127.0.0.1:" + ports[1]
	c.server = "https://127.0.0.1:" + ports[2]

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return err
	}
	files := map[string]string{
		"token.csv": c.token + ",rehearse,1,system:masters\n",
		"sa.key":    string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})),
	}
	for name, text := range files {
		if err := os.WriteFile(c.file(name), []byte(text), 0o600); err != nil {
			return err
		}
	}

	if err := c.run("etcd",
		"--data-dir="+c.file("etcd"),
		"--listen-client-urls="+c.etcd, "--advertise-client-urls="+c.etcd,
		"--listen-peer-urls="+peer, "--initial-advertise-peer-urls="+peer, "--initial-cluster=default="+peer,
		// The data is thrown away after the run, so it never has to reach the disk.
		"--unsafe-no-fsync",
	); err != nil {
		return err
	}
	args := []string{
		"--etcd-servers=" + c.etcd,
		"--bind-address=127.0.0.1", "--secure-port=" + ports[2], "--cert-dir=" + c.file("certs"),
		"--token-auth-file=" + c.file("token.csv"), "--authorization-mode=AlwaysAllow", "--allow-privileged=true",
		"--service-account-issuer=https://rehearse.invalid",
		"--service-account-key-file=" + c.file("sa.key"), "--service-account-signing-key-file=" + c.file("sa.key"),
		// Service accounts are not copied, and Pods never run, so nothing needs one.
		"--disable-admission-plugins=ServiceAccount",
	}
	if opts.FastCrash {
		args = append(args, "--default-not-ready-toleration-seconds=3", "--default-unreachable-toleration-seconds=3")
	}
	if err := c.run("kube-apiserver", args...); err != nil {
		return err
	}

	c.Config = &rest.Config{
		Host: c.server, BearerToken: c.token, QPS: -1,
		TLSClientConfig: rest.TLSClientConfig{Insecure: true},
	}
	c.Client, err = kubernetes.NewForConfig(c.Config)
	if err != nil {
		return err
	}
	deadline := time.Now().Add(60 * time.Second)
	for {
		_, err := c.Client.Discovery().RESTClient().Get().AbsPath("/readyz").DoRaw(ctx)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil || time.Now().After(deadline) {
			return fmt.Errorf("the API server of the copy did not start: %w\n%s", err, c.tail("kube-apiserver"))
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// write puts objects straight into etcd. The API server would give every
// object a new identity and reset the state of every Pod.
func (c *Copy) write(ctx context.Context, objects []snapshot.Object) error {
	for _, o := range objects {
		kind, ok := snapshot.KindOf(o.Kind())
		if !ok {
			continue
		}
		value, err := json.Marshal(o)
		if err != nil {
			return err
		}
		body, err := json.Marshal(map[string]string{
			"key":   base64.StdEncoding.EncodeToString([]byte(path.Join("/registry", kind.Store, o.Namespace(), o.Name()))),
			"value": base64.StdEncoding.EncodeToString(value),
		})
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.etcd+"/v3/kv/put", bytes.NewReader(body))
		if err != nil {
			return err
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		res.Body.Close()
		if res.StatusCode != http.StatusOK {
			return fmt.Errorf("write %s %s: %s", o.Kind(), o.Name(), res.Status)
		}
	}
	return nil
}

func (c *Copy) startControllers(opts Options) error {
	ports, err := freePorts(3)
	if err != nil {
		return err
	}
	kubeconfig := c.file("kubeconfig")
	config := fmt.Sprintf(`{"apiVersion":"v1","kind":"Config","current-context":"copy",
"contexts":[{"name":"copy","context":{"cluster":"copy","user":"copy"}}],
"clusters":[{"name":"copy","cluster":{"server":%q,"insecure-skip-tls-verify":true}}],
"users":[{"name":"copy","user":{"token":%q}}]}`, c.server, c.token)
	delay := strconv.FormatInt(opts.PodStart.Milliseconds(), 10)
	args := []string{
		"--kubeconfig=" + kubeconfig, "--bind-address=127.0.0.1", "--secure-port=" + ports[1],
		"--leader-elect=false", "--kube-api-qps=2000", "--kube-api-burst=4000",
		"--controllers=" + strings.Join(controllers, ","),
	}
	lease := "40"
	if opts.FastCrash {
		lease = "4"
		args = append(args, "--node-monitor-period=500ms", "--node-monitor-grace-period=5s",
			"--node-eviction-rate=20", "--secondary-node-eviction-rate=20")
	}
	return errors.Join(
		os.WriteFile(kubeconfig, []byte(config), 0o600),
		os.WriteFile(c.file("stages.yaml"), []byte(strings.ReplaceAll(stages, "START_MILLISECONDS", delay)), 0o600),
		c.run("kube-scheduler",
			"--kubeconfig="+kubeconfig, "--bind-address=127.0.0.1", "--secure-port="+ports[0],
			"--leader-elect=false", "--kube-api-qps=2000", "--kube-api-burst=4000"),
		c.run("kube-controller-manager", args...),
		c.run("kwok",
			"--kubeconfig="+kubeconfig, "--config="+c.file("stages.yaml"), "--manage-all-nodes=true",
			"--server-address=127.0.0.1:"+ports[2], "--node-lease-duration-seconds="+lease),
	)
}

func (c *Copy) file(name string) string { return filepath.Join(c.dir, name) }

func (c *Copy) run(name string, args ...string) error {
	cmd := exec.Command(filepath.Join(c.bin, name), args...)
	cmd.Dir = c.dir
	return c.start(name, cmd)
}

func (c *Copy) start(name string, cmd *exec.Cmd) error {
	log, err := os.Create(c.file(name + ".log"))
	if err != nil {
		return err
	}
	defer log.Close()
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		return err
	}
	p := &process{name: name, cmd: cmd, done: make(chan struct{})}
	go func() {
		cmd.Wait()
		close(p.done)
	}()
	c.procs = append(c.procs, p)
	return nil
}

func (c *Copy) tail(name string) string {
	data, _ := os.ReadFile(c.file(name + ".log"))
	return string(data[max(0, len(data)-1500):])
}

// freePorts holds all listeners open until every port is known, so one copy
// never gets the same port twice.
func freePorts(n int) ([]string, error) {
	var ports []string
	for range n {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		defer l.Close()
		ports = append(ports, strconv.Itoa(l.Addr().(*net.TCPAddr).Port))
	}
	return ports, nil
}
