package kube

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sync"
)

// Version is the Kubernetes version every copy runs.
const Version = "v1.36.1"

const (
	etcdVersion = "v3.6.10"
	kwokVersion = "v0.8.0"
)

type binary struct {
	name string
	url  string
	// member is the file to take out of an archive. Empty means the download
	// is the program itself.
	member string
}

// checksums holds the SHA-256 of each unpacked program, by platform.
var checksums = map[string]map[string]string{
	"darwin/arm64": {
		"etcd":                    "7317b5dd56698abafbad65bbdd3a0febff292b496fb4d376a2fc4ec3d3f96e2f",
		"kube-apiserver":          "e46d979646eff9117b90691dfeac0cf5d711e8c5c6a3a13a64ba928f5414e793",
		"kube-controller-manager": "f115b6bba50420e7a39b1bcab3b30d3dbf0e673d2968869f751705f703cb9c7e",
		"kube-scheduler":          "a4c4bbfcd18fa843ad220afb84822446a867922dcee4ae5a15b4583d8e378356",
		"kwok":                    "69a064ec98d37844d9d742b5b28ff57825659a983ccc3e208daa6948b94d64ba",
	},
	"linux/amd64": {
		"etcd":                    "a70fcd635089b723a78c931dcf1a11e5a0673baa56f239030078438909f6bf51",
		"kube-apiserver":          "9b4dba0a5b945f1fe0ce18f47535c5ff0c46ae384f9222047bce39fe91b6023e",
		"kube-controller-manager": "41a41cd08f8035661848e883479816d5e65f832a461c004840eb2cd54998af08",
		"kube-scheduler":          "37729fdcd47c791cbebe413951150f58d36e05cbc759ad77e5cf66196fccbec8",
		"kwok":                    "f5a4385a2ae1b9dd7f8acae18e002a75c0ebba124ae9d7259aa8dadb50711f46",
	},
	"linux/arm64": {
		"etcd":                    "c2fa6187b464761bc5471109715a35c20d5b7c139ae3a6044673984a44b06e86",
		"kube-apiserver":          "4652cb7637891e9ca1c639802a3a4e7c658c6291fdaa8bcbd173b0d610a7b290",
		"kube-controller-manager": "100b2da64ff32467334eab1c9c17eeab16588b7b7de30a3d4c5d8375c43634e4",
		"kube-scheduler":          "0598118032b5b5780fb1c0f3b79f295ac706dcd4294d2963ca1ea9f388b50b73",
		"kwok":                    "628f7d277860f524a2a775c217adcc58828e7b59ab0933680315784f1b8b0e37",
	},
}

func binaries(goos, goarch string) []binary {
	// Kubernetes publishes these programs for Linux only. The KWOK project
	// builds the same source for macOS.
	k8s := fmt.Sprintf("https://dl.k8s.io/release/%s/bin/%s/%s/", Version, goos, goarch)
	etcd := binary{
		name:   "etcd",
		url:    fmt.Sprintf("https://github.com/etcd-io/etcd/releases/download/%[1]s/etcd-%[1]s-%[2]s-%[3]s.tar.gz", etcdVersion, goos, goarch),
		member: "etcd",
	}
	if goos == "darwin" {
		k8s = fmt.Sprintf("https://github.com/kwok-ci/k8s/releases/download/%s-kwok.0-%s-%s/", Version, goos, goarch)
		etcd.url = fmt.Sprintf("https://github.com/etcd-io/etcd/releases/download/%[1]s/etcd-%[1]s-%[2]s-%[3]s.zip", etcdVersion, goos, goarch)
	}
	return []binary{
		etcd,
		{name: "kube-apiserver", url: k8s + "kube-apiserver"},
		{name: "kube-controller-manager", url: k8s + "kube-controller-manager"},
		{name: "kube-scheduler", url: k8s + "kube-scheduler"},
		{name: "kwok", url: fmt.Sprintf("https://github.com/kubernetes-sigs/kwok/releases/download/%s/kwok-%s-%s", kwokVersion, goos, goarch)},
	}
}

// Binaries returns a folder with every program a copy needs. Missing programs
// are downloaded once and checked.
func Binaries(ctx context.Context, log io.Writer) (string, error) {
	platform := runtime.GOOS + "/" + runtime.GOARCH
	sums, ok := checksums[platform]
	if !ok {
		return "", fmt.Errorf("rehearse runs on macOS with Apple silicon and on Linux, not on %s", platform)
	}
	cache, err := os.UserCacheDir()
	if err != nil {
		return "", err
	}
	dir := filepath.Join(cache, "rehearse", Version)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	var failed []error
	for _, b := range binaries(runtime.GOOS, runtime.GOARCH) {
		target := filepath.Join(dir, b.name)
		if _, err := os.Stat(target); err == nil {
			continue
		}
		wg.Go(func() {
			fmt.Fprintf(log, "downloading %s\n", b.name)
			if err := download(ctx, b, sums[b.name], target); err != nil {
				mu.Lock()
				failed = append(failed, fmt.Errorf("%s: %w", b.name, err))
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return dir, errors.Join(failed...)
}

func download(ctx context.Context, b binary, want, target string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, b.url, nil)
	if err != nil {
		return err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("%s answered %s", b.url, res.Status)
	}
	data, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	if b.member != "" {
		if data, err = unpack(b.url, data, b.member); err != nil {
			return err
		}
	}
	sum := sha256.Sum256(data)
	if got := hex.EncodeToString(sum[:]); got != want {
		return fmt.Errorf("checksum is %s, want %s", got, want)
	}
	// Rename so that an interrupted write never looks like a finished one.
	if err := os.WriteFile(target+".part", data, 0o755); err != nil {
		return err
	}
	return os.Rename(target+".part", target)
}

func unpack(url string, data []byte, member string) ([]byte, error) {
	if path.Ext(url) == ".zip" {
		r, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			return nil, err
		}
		for _, f := range r.File {
			if path.Base(f.Name) == member && !f.FileInfo().IsDir() {
				rc, err := f.Open()
				if err != nil {
					return nil, err
				}
				defer rc.Close()
				return io.ReadAll(rc)
			}
		}
		return nil, fmt.Errorf("%s is not in the archive", member)
	}
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	for r := tar.NewReader(gz); ; {
		h, err := r.Next()
		if err != nil {
			return nil, fmt.Errorf("%s is not in the archive: %w", member, err)
		}
		if h.Typeflag == tar.TypeReg && path.Base(h.Name) == member {
			return io.ReadAll(r)
		}
	}
}
