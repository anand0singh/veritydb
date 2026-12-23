package main

import (
	"testing"
)

func TestPhase07VerifyRunnerFailureAndFormatPropagation(t *testing.T) {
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
				{Name: "go_fmt_check", Status: "FAIL"},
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
				{Name: "go_fmt_check", Status: "PASS"},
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

	// Verify execFmtCheck explicitly fails when gofmt -l prints unformatted files even with exit code 0!
	tmpDir := t.TempDir()
	fmtFail := execFmtCheck(tmpDir, func(_ string, _ []string, _ []string) ([]byte, int, error) {
		return []byte("internal/statemachine/machine.go\n"), 0, nil
	}, "go_fmt_check", []string{"P07-INT-09"}, nil)
	if fmtFail.Status != "FAIL" {
		t.Fatalf("execFmtCheck failed to reject unformatted gofmt -l output: %+v", fmtFail)
	}
	fmtPass := execFmtCheck(tmpDir, func(_ string, _ []string, _ []string) ([]byte, int, error) {
		return []byte("   \n"), 0, nil
	}, "go_fmt_check", []string{"P07-INT-09"}, nil)
	if fmtPass.Status != "PASS" {
		t.Fatalf("execFmtCheck falsely rejected clean gofmt -l output: %+v", fmtPass)
	}
}
