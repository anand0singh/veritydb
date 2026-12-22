package main

import (
	"testing"
)

func TestPhase06VerifyRunnerFailurePropagation(t *testing.T) {
	cases := []struct {
		name   string
		hostOS string
		checks []CheckRecord
		want   string
	}{
		{
			name:   "empty_checks_denied",
			hostOS: "linux",
			checks: nil,
			want:   "NO-GO",
		},
		{
			name:   "fail_never_masked_by_later_pass",
			hostOS: "linux",
			checks: []CheckRecord{
				{Name: "go_vet", Status: "FAIL"},
				{Name: "go_test_all", Status: "PASS"},
			},
			want: "NO-GO",
		},
		{
			name:   "blocked_race_denies_go",
			hostOS: "linux",
			checks: []CheckRecord{
				{Name: "go_test_all", Status: "PASS"},
				{Name: "go_test_race", Status: "BLOCKED"},
			},
			want: "NO-GO",
		},
		{
			name:   "windows_host_denies_go_even_if_passed",
			hostOS: "windows",
			checks: []CheckRecord{
				{Name: "go_test_all", Status: "PASS"},
				{Name: "go_test_race", Status: "PASS"},
			},
			want: "NO-GO",
		},
		{
			name:   "linux_all_pass_grants_go",
			hostOS: "linux",
			checks: []CheckRecord{
				{Name: "go_test_all", Status: "PASS"},
				{Name: "go_test_race", Status: "PASS"},
			},
			want: "GO",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := aggregateDecision(tc.checks, tc.hostOS)
			if got != tc.want {
				t.Fatalf("aggregateDecision(%v, %q) = %q, want %q", tc.checks, tc.hostOS, got, tc.want)
			}
		})
	}
}
