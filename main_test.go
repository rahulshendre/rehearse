package main

import (
	"strings"
	"testing"

	"github.com/rahulshendre/rehearse/internal/rehearse"
)

func TestVerdictCountsEachResult(t *testing.T) {
	effect := func(r rehearse.Result, ready int) rehearse.Run {
		return rehearse.Run{Effects: []rehearse.Effect{{Workload: "a", Result: r, Ready: ready, Before: 2}}}
	}
	report := rehearse.Summarize([]rehearse.Run{
		effect(rehearse.Short, 1), effect(rehearse.Down, 0), effect(rehearse.Short, 1), effect(rehearse.Fine, 2),
	})
	if got, want := verdict(report.Lines[0], report.Runs), "down in 1 and short in 2 of 4, 0/2 left"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	if got, want := verdict(rehearse.Line{}, 4), "fine in 4 of 4"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestHelpIsNoError(t *testing.T) {
	var out, log strings.Builder
	if err := run(t.Context(), []string{"--help"}, &out, &log); err != nil || out.String() != usage || log.Len() > 0 {
		t.Errorf("got %v, %q and %q", err, out.String(), log.String())
	}
}
