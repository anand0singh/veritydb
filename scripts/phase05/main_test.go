package main

import "testing"

func TestPhase05VerifyRunnerFailurePropagation(t *testing.T) {
	if got := aggregateDecision([]CheckRecord{
		{Name: "a", Status: "PASS"},
		{Name: "b", Status: "FAIL"},
	}, "linux"); got != "NO_GO" {
		t.Fatalf("aggregateDecision with FAIL = %q, want NO_GO", got)
	}
	if got := aggregateDecision([]CheckRecord{
		{Name: "a", Status: "PASS"},
		{Name: "b", Status: "BLOCKED"},
	}, "linux"); got != "NO_GO" {
		t.Fatalf("aggregateDecision with BLOCKED = %q, want NO_GO", got)
	}
	if got := aggregateDecision([]CheckRecord{
		{Name: "a", Status: "PASS"},
	}, "windows"); got != "NO_GO" {
		t.Fatalf("aggregateDecision on windows = %q, want NO_GO", got)
	}
	if got := aggregateDecision(nil, "linux"); got != "NO_GO" {
		t.Fatalf("aggregateDecision empty = %q, want NO_GO", got)
	}
	if got := aggregateDecision([]CheckRecord{
		{Name: "a", Status: "PASS"},
	}, "linux"); got != "GO" {
		t.Fatalf("aggregateDecision Linux all-PASS = %q, want GO", got)
	}
}
