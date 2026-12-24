package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"veritydb/internal/model"
)

// runHealth performs a passive HTTP GET against /health/ready (default) or /health/live.
// It never submits transactions, logged read barriers, or follows redirects, making it
// safe for frequent shell-free container HEALTHCHECK invocations.
func runHealth(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("health", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", "127.0.0.1:18000", "node client host:port or base HTTP URL")
	liveOnly := fs.Bool("live", false, "query /health/live instead of passive /health/ready")
	timeoutMS := fs.Int("timeout-ms", 2000, "passive HTTP probe timeout in milliseconds")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || strings.TrimSpace(*addr) == "" || *timeoutMS <= 0 {
		fmt.Fprintln(stderr, "usage: verityd health [--addr host:port|url] [--live] [--timeout-ms N] [--json]")
		return 2
	}
	base := strings.TrimSpace(*addr)
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		base = "http://" + base
	}
	base = strings.TrimRight(base, "/")
	path := "/health/ready"
	if *liveOnly {
		path = "/health/live"
	}

	to := time.Duration(*timeoutMS) * time.Millisecond
	tr := &http.Transport{
		Proxy:                  nil,
		DisableKeepAlives:      true,
		ResponseHeaderTimeout:  to,
		MaxResponseHeaderBytes: 32 << 10,
	}
	defer tr.CloseIdleConnections()
	cl := &http.Client{
		Transport: tr,
		Timeout:   to,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), to)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return writeError(stderr, *jsonOut, 2, model.WrapError(model.ErrInvalidConfig, model.CategoryValidation, "addr", "invalid health endpoint", err))
	}
	resp, err := cl.Do(req)
	if err != nil {
		return writeError(stderr, *jsonOut, 1, model.WrapError(model.ErrIO, model.CategoryStorage, "health", "health probe failed", err))
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return writeError(stderr, *jsonOut, 1, model.WrapError(model.ErrIO, model.CategoryStorage, "health", "failed reading health response", err))
	}
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		return writeError(stderr, *jsonOut, 1, model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "health", "malformed health JSON response", err))
	}

	if *jsonOut {
		payload["http_status"] = resp.StatusCode
		payload["endpoint"] = base + path
		payload["passive"] = true
		_ = json.NewEncoder(stdout).Encode(payload)
	} else {
		fmt.Fprintf(stdout, "health %s http=%d status=%v node=%v passive=true\n",
			path, resp.StatusCode, payload["status"], payload["node_id"])
	}
	if resp.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}
