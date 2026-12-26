// Command rehearse tries a change on copies of a Kubernetes cluster and shows
// what goes down.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog/v2"

	"github.com/rahulshendre/rehearse/internal/kube"
	"github.com/rahulshendre/rehearse/internal/rehearse"
	"github.com/rahulshendre/rehearse/internal/snapshot"
)

const usage = `Usage:
  rehearse snapshot <file>   read the current cluster and write it to a file
  rehearse upgrade <file>    replace every machine by a new one, as a cloud upgrade does
  rehearse drain <file>      empty each machine in turn
  rehearse crash <file>      lose each machine in turn, or each zone with --zones

Add --help after a command to see its flags.
`

var errHurt = errors.New("")

func main() {
	// The client library reports every connection that ends with a copy.
	klog.SetLogger(logr.Discard())
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	switch {
	case errors.Is(err, errHurt):
		os.Exit(1)
	case err != nil:
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(2)
	}
}

func run(ctx context.Context, args []string, out, log io.Writer) error {
	if len(args) == 1 && slices.Contains([]string{"help", "-h", "-help", "--help"}, args[0]) {
		fmt.Fprint(out, usage)
		return nil
	}
	if len(args) < 2 {
		fmt.Fprint(log, usage)
		return errors.New("a command and a file are needed")
	}
	command, file := args[0], args[1]
	flags := flag.NewFlagSet("rehearse "+command, flag.ExitOnError)
	runs := flags.Int("runs", 20, "copies to try for each event")
	parallel := flags.Int("parallel", 3, "copies that run at the same time, about 700 MB of memory each")
	kubeContext := flags.String("context", "", "snapshot: context in your kubeconfig")
	zones := flags.Bool("zones", false, "crash: lose whole zones instead of single machines")
	upgraded := flags.Bool("after-upgrade", false, "crash with --zones: every copy goes through an upgrade first")
	only := flags.String("only", "", "drain and crash: a single machine, or a single zone with --zones")
	asJSON := flags.Bool("json", false, "print every run as JSON")
	atOnce := flags.Int("at-once", 1, "upgrade: machines emptied at the same time")
	extra := flags.Int("extra", 0, "upgrade: new machines started first (default two for each zone)")
	stall := flags.Duration("stall", 0, "upgrade: how long it hangs after the first new machines, with all old ones cordoned")
	podStart := flags.Duration("pod-start", 20*time.Second, "drain and upgrade: how long your Pods need to become ready")
	var cpu, memory resource.QuantityValue
	with := flags.String("with", "", "file with changes to try: the same events run again with them")
	alongside := flags.String("alongside", "", "command to run next to every copy, such as a controller; KUBECONFIG leads it to the copy, where waiting times are 20 times shorter")
	flags.Var(&cpu, "reserve-cpu", "upgrade: CPU that a new machine keeps for itself on top of the old amount")
	flags.Var(&memory, "reserve-memory", "upgrade: memory that a new machine keeps for itself on top of the old amount")
	if strings.HasPrefix(file, "-") {
		return flags.Parse(args[1:])
	}
	if err := flags.Parse(args[2:]); err != nil {
		return err
	}
	if *runs < 1 || *parallel < 1 || *atOnce < 1 {
		return errors.New("--runs, --parallel and --at-once must be at least 1")
	}

	if *zones && command != "crash" {
		return errors.New("--zones only works with crash")
	}
	if *upgraded && !*zones {
		return errors.New("--after-upgrade only works with crash --zones")
	}
	if command == "snapshot" {
		return take(ctx, *kubeContext, file, out)
	}
	if !slices.Contains([]string{"upgrade", "drain", "crash"}, command) {
		fmt.Fprint(log, usage)
		return fmt.Errorf("unknown command %q", command)
	}
	objects, err := snapshot.Load(file)
	if err != nil {
		return err
	}
	bin, err := kube.Binaries(ctx, log)
	if err != nil {
		return err
	}
	var changes []snapshot.Object
	if *with != "" {
		if changes, err = snapshot.Read(*with); err != nil {
			return err
		}
	}

	type test struct {
		name  string
		event rehearse.Event
	}
	var tests []test
	upgrade := rehearse.Upgrade{
		AtOnce: *atOnce, Extra: *extra, PodStart: *podStart, Stall: *stall, ReserveCPU: cpu.Quantity, ReserveMemory: memory.Quantity,
	}
	if command == "upgrade" {
		tests = append(tests, test{"upgrade", upgrade})
	} else {
		nodes, inZones := machines(objects)
		if *zones {
			if len(inZones) == 0 {
				return errors.New("no machine has the label topology.kubernetes.io/zone")
			}
			for _, z := range inZones {
				if *only == "" || z == *only {
					name := "lose zone " + z
					if *upgraded {
						name += " after an upgrade"
					}
					tests = append(tests, test{name, rehearse.Crash{Zone: z}})
				}
			}
		} else {
			for _, n := range nodes {
				if *only != "" && n != *only {
					continue
				}
				if command == "drain" {
					tests = append(tests, test{"drain " + n, rehearse.Drain{Node: n, PodStart: *podStart}})
				} else {
					tests = append(tests, test{"lose " + n, rehearse.Crash{Node: n}})
				}
			}
		}
		if len(tests) == 0 {
			return fmt.Errorf("the cluster has no %q", *only)
		}
	}
	runner := rehearse.Runner{Bin: bin, Log: log, Slots: make(chan struct{}, *parallel), Alongside: strings.Fields(*alongside)}
	if *upgraded {
		runner.First = rehearse.BeforeCrash(upgrade)
	}
	begin := func(name string, changes []snapshot.Object, event rehearse.Event) <-chan rehearse.Report {
		done := make(chan rehearse.Report, 1)
		go func() { done <- rehearse.Summarize(runner.Repeat(ctx, name, objects, changes, event, *runs)) }()
		return done
	}
	type pair struct{ before, after <-chan rehearse.Report }
	pairs := make([]pair, len(tests))
	for i, t := range tests {
		pairs[i].before = begin(t.name, nil, t.event)
		if *with != "" {
			pairs[i].after = begin(t.name+" with "+*with, changes, t.event)
		}
	}
	hurt := false
	for i, t := range tests {
		report := <-pairs[i].before
		if *with != "" {
			after := <-pairs[i].after
			if *asJSON {
				err = errors.Join(printJSON(out, t.name, report), printJSON(out, t.name+" with "+*with, after))
			} else {
				compare(out, t.name, *with, report, after)
			}
			report = after
		} else if *asJSON {
			err = printJSON(out, t.name, report)
		} else {
			show(out, t.name, report)
		}
		if err != nil {
			return err
		}
		hurt = hurt || !report.Passed()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if hurt {
		return errHurt
	}
	return nil
}

func take(ctx context.Context, kubeContext, file string, out io.Writer) error {
	config, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		clientcmd.NewDefaultClientConfigLoadingRules(),
		&clientcmd.ConfigOverrides{CurrentContext: kubeContext},
	).ClientConfig()
	if err != nil {
		return err
	}
	client, err := dynamic.NewForConfig(config)
	if err != nil {
		return err
	}
	objects, err := snapshot.Take(ctx, client)
	if err != nil {
		return err
	}
	if err := snapshot.Save(file, objects); err != nil {
		return err
	}
	fmt.Fprintf(out, "Wrote %d objects to %s.\n", len(objects), file)
	return nil
}

// machines lists worker machines and the zones they are in.
func machines(objects []snapshot.Object) (nodes, zones []string) {
	for _, o := range objects {
		if o.Kind() != "Node" {
			continue
		}
		labels, _ := o.Meta()["labels"].(map[string]any)
		if _, control := labels["node-role.kubernetes.io/control-plane"]; control {
			continue
		}
		nodes = append(nodes, o.Name())
		if zone, _ := labels["topology.kubernetes.io/zone"].(string); zone != "" {
			zones = append(zones, zone)
		}
	}
	slices.Sort(nodes)
	slices.Sort(zones)
	return nodes, slices.Compact(zones)
}

func show(out io.Writer, name string, r rehearse.Report) {
	fmt.Fprintf(out, "\n%s, %d copies\n", name, r.Copies())
	remarks(out, r)
	if r.Runs > 0 && len(r.Lines) == 0 {
		fmt.Fprintln(out, "  every service kept serving")
	}
	w := tabwriter.NewWriter(out, 0, 0, 3, ' ', 0)
	for _, l := range r.Lines {
		fmt.Fprintf(w, "  %s\t%s\t%s\n", l.Workload, verdict(l, r.Runs), l.Worst.Why)
	}
	w.Flush()
}

// printJSON writes one line for each event.
func printJSON(out io.Writer, name string, r rehearse.Report) error {
	return json.NewEncoder(out).Encode(map[string]any{"event": name, "runs": r.All})
}

func compare(out io.Writer, name, with string, before, after rehearse.Report) {
	fmt.Fprintf(out, "\n%s, %d copies now and %d with the change\n", name, before.Copies(), after.Copies())
	for _, side := range []struct {
		label string
		r     rehearse.Report
	}{{"now", before}, {"with " + with, after}} {
		var b strings.Builder
		remarks(&b, side.r)
		if b.Len() > 0 {
			fmt.Fprintf(out, " %s:\n%s", side.label, b.String())
		}
	}
	old, changed := before.ByWorkload(), after.ByWorkload()
	w := tabwriter.NewWriter(out, 0, 0, 3, ' ', 0)
	fmt.Fprintf(w, "  \tNOW\tWITH %s\n", with)
	names := map[string]bool{}
	for n := range old {
		names[n] = true
	}
	for n := range changed {
		names[n] = true
	}
	for _, n := range slices.Sorted(maps.Keys(names)) {
		fmt.Fprintf(w, "  %s\t%s\t%s\n", n, verdict(old[n], before.Runs), verdict(changed[n], after.Runs))
	}
	w.Flush()
}

func verdict(l rehearse.Line, runs int) string {
	if runs == 0 {
		return "no result"
	}
	if l.Hurt == 0 {
		return fmt.Sprintf("fine in %d of %d", runs, runs)
	}
	var parts []string
	for _, r := range []rehearse.Result{rehearse.Down, rehearse.Interrupted, rehearse.Short} {
		if n := l.Times[r]; n > 0 {
			parts = append(parts, fmt.Sprintf("%s in %d", r, n))
		}
	}
	return fmt.Sprintf("%s of %d, %d/%d left", strings.Join(parts, " and "), runs, l.Worst.Ready, l.Worst.Before)
}

func remarks(out io.Writer, r rehearse.Report) {
	for _, why := range r.Unknown {
		fmt.Fprintf(out, "  no result from one copy: %s\n", why)
	}
	if n := len(r.Stuck); n > 0 {
		fmt.Fprintf(out, "  the change did not roll out in %d of %d: %s\n", n, r.Copies(), r.Stuck[0])
	}
	for _, s := range slices.Sorted(maps.Keys(r.Short)) {
		fmt.Fprintf(out, "  before the event %s (%d of %d)\n", s, r.Short[s], r.Runs)
	}
	if n := len(r.Blocked); n > 0 {
		fmt.Fprintf(out, "  stuck in %d of %d: %s\n", n, r.Runs, r.Blocked[0])
	}
	for _, workload := range slices.Sorted(maps.Keys(r.Crowded)) {
		fmt.Fprintf(out, "  afterwards all Pods of %s share one machine (%d of %d)\n", workload, r.Crowded[workload], r.Runs)
	}
}
