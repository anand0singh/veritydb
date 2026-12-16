package main

import (
	"testing"
)

func TestVerifyRunnerFailurePropagation(t *testing.T) {
	// Verify that an earlier FAIL or BLOCKED record is never masked by subsequent PASSes,
	// even on Linux.
	checksWithFail := []CheckRecord{
		{Name: "step1", Status: "PASS"},
		{Name: "step2", Status: "FAIL"},
		{Name: "step3", Status: "PASS"},
	}
	if got := aggregateStatus(checksWithFail, "linux"); got != "NO-GO" {
		t.Fatalf("aggregateStatus with middle FAIL = %q, want NO-GO", got)
	}

	checksWithBlocked := []CheckRecord{
		{Name: "step1", Status: "PASS"},
		{Name: "step2", Status: "BLOCKED"},
		{Name: "step3", Status: "PASS"},
	}
	if got := aggregateStatus(checksWithBlocked, "linux"); got != "NO-GO" {
		t.Fatalf("aggregateStatus with BLOCKED = %q, want NO-GO", got)
	}

	allPass := []CheckRecord{
		{Name: "step1", Status: "PASS"},
		{Name: "step2", Status: "PASS"},
	}
	if got := aggregateStatus(allPass, "linux"); got != "GO" {
		t.Fatalf("aggregateStatus all PASS on linux = %q, want GO", got)
	}
	if got := aggregateStatus(allPass, "windows"); got != "NO-GO" {
		t.Fatalf("aggregateStatus all PASS on non-authoritative windows = %q, want NO-GO", got)
	}
}
