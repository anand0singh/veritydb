package main

import (
	"testing"
)

func TestPhase04VerifyRunnerFailurePropagation(t *testing.T) {
	if got := aggregateStatus([]CheckRecord{
		{Name: "a", Status: "PASS"},
		{Name: "b", Status: "FAIL"},
		{Name: "c", Status: "PASS"},
	}, "linux"); got != "NO-GO" {
		t.Fatalf("aggregateStatus with FAIL = %q, want NO-GO", got)
	}
	if got := aggregateStatus([]CheckRecord{
		{Name: "a", Status: "PASS"},
		{Name: "b", Status: "BLOCKED"},
	}, "linux"); got != "NO-GO" {
		t.Fatalf("aggregateStatus with BLOCKED = %q, want NO-GO", got)
	}
	if got := aggregateStatus([]CheckRecord{
		{Name: "a", Status: "PASS"},
	}, "windows"); got != "NO-GO" {
		t.Fatalf("aggregateStatus non-Linux = %q, want NO-GO", got)
	}
	if got := aggregateStatus(nil, "linux"); got != "NO-GO" {
		t.Fatalf("aggregateStatus empty checks = %q, want NO-GO", got)
	}
	if got := aggregateStatus([]CheckRecord{
		{Name: "a", Status: "PASS"},
	}, "linux"); got != "GO" {
		t.Fatalf("aggregateStatus Linux all-PASS = %q, want GO", got)
	}
}
