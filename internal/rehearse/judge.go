package rehearse

import (
	"cmp"
	"slices"
)

// Result is what happened to one workload in one run, from good to bad.
type Result int

// MarshalText writes the name of the result into JSON.
func (r Result) MarshalText() ([]byte, error) { return []byte(r.String()), nil }

const (
	Fine Result = iota
	// Short means it served the whole time, but ends with fewer Pods.
	Short
	// Interrupted means no Pod was ready at some moment, and at least one is
	// ready at the end.
	Interrupted
	// Down means no Pod is ready at the end.
	Down
)

func (r Result) String() string {
	return [...]string{"fine", "short", "interrupted", "down"}[r]
}

// judge compares a workload before and after. A workload that was already
// short is only blamed for what it lost.
func judge(before, lowest, after int) Result {
	switch {
	case before == 0:
		return Fine
	case after == 0:
		return Down
	case lowest == 0:
		return Interrupted
	case after < before:
		return Short
	}
	return Fine
}

// Effect is the outcome of one workload in one run.
type Effect struct {
	Workload string
	Result   Result
	Ready    int
	Before   int
	Why      string
	// Elsewhere means that none of its Pods ran on a machine that was hit.
	Elsewhere bool
	// Crowded means that Pods on several machines ended up on a single one.
	Crowded bool
}

// Run is one rehearsal on one copy.
type Run struct {
	Effects []Effect
	// Short lists workloads that lacked Pods before anything happened.
	Short []string
	// Blocked says why an upgrade could not finish.
	Blocked string
	// Stuck says why the changes could not roll out, so nothing was tested.
	Stuck string
	// Unknown says why this run proves nothing.
	Unknown string
}

// Line sums up one workload over all runs.
type Line struct {
	Workload string
	Worst    Effect
	// Hurt counts the runs in which the workload was not fine.
	Hurt int
	// Times counts the runs for each result.
	Times map[Result]int
}

// Report sums up repeated runs of one rehearsal.
type Report struct {
	// All holds every run as it happened.
	All []Run
	// Runs counts the copies in which the event took place.
	Runs    int
	Unknown []string
	Stuck   []string
	Blocked []string
	Lines   []Line
	// Short counts, for each workload that lacked Pods before the event, the
	// runs in which it did.
	Short map[string]int
	// Crowded counts, for each workload, the runs that left all of its Pods on
	// one machine.
	Crowded map[string]int
}

// Passed reports whether every copy gave a result and no workload was hurt.
func (r Report) Passed() bool {
	return r.Runs > 0 && len(r.Unknown)+len(r.Stuck)+len(r.Blocked)+len(r.Lines) == 0
}

// Copies counts all copies, with or without a result.
func (r Report) Copies() int { return r.Runs + len(r.Unknown) + len(r.Stuck) }

// ByWorkload returns the lines by workload name.
func (r Report) ByWorkload() map[string]Line {
	out := map[string]Line{}
	for _, l := range r.Lines {
		out[l.Workload] = l
	}
	return out
}

// Summarize combines runs. Runs that prove nothing are counted apart and never
// as a pass.
func Summarize(runs []Run) Report {
	rep := Report{All: runs, Short: map[string]int{}, Crowded: map[string]int{}}
	lines := map[string]*Line{}
	for _, run := range runs {
		if run.Unknown != "" {
			rep.Unknown = append(rep.Unknown, run.Unknown)
			continue
		}
		if run.Stuck != "" {
			rep.Stuck = append(rep.Stuck, run.Stuck)
			continue
		}
		rep.Runs++
		for _, s := range run.Short {
			rep.Short[s]++
		}
		if run.Blocked != "" {
			rep.Blocked = append(rep.Blocked, run.Blocked)
		}
		for _, e := range run.Effects {
			if e.Crowded {
				rep.Crowded[e.Workload]++
			}
			if e.Result == Fine {
				continue
			}
			l := lines[e.Workload]
			if l == nil {
				l = &Line{Workload: e.Workload, Times: map[Result]int{}}
				lines[e.Workload] = l
			}
			l.Hurt++
			l.Times[e.Result]++
			if e.Result > l.Worst.Result {
				l.Worst = e
			}
		}
	}
	for _, l := range lines {
		rep.Lines = append(rep.Lines, *l)
	}
	slices.SortFunc(rep.Lines, func(a, b Line) int {
		return cmp.Or(cmp.Compare(b.Worst.Result, a.Worst.Result), cmp.Compare(b.Hurt, a.Hurt), cmp.Compare(a.Workload, b.Workload))
	})
	return rep
}
