package clusterctl

import (
	"bytes"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
)

const maxControlBodyBytes = 64 << 10

// ControlRequest is the bounded local IPC request accepted by the foreground supervisor.
// It strictly forbids arbitrary PIDs, paths, or executables.
type ControlRequest struct {
	Action string `json:"action"` // status | leader | stop-node | start-node | restart-node | kill-node | down
	NodeID string `json:"node_id,omitempty"`
	Token  string `json:"token,omitempty"`
}

// NodeRuntimeView summarizes one supervised child process and its latest passive status.
type NodeRuntimeView struct {
	NodeID         string `json:"node_id"`
	ProcessState   string `json:"process_state"` // running | stopped | exited | failed
	PID            int    `json:"pid,omitempty"`
	LaunchCount    int    `json:"launch_count"`
	LastExitError  string `json:"last_exit_error,omitempty"`
	LastExitCode   *int   `json:"last_exit_code,omitempty"`
	ClientAddr     string `json:"client_addr"`
	PeerAddr       string `json:"peer_addr"`
	LogPath        string `json:"log_path"`
	Reachable      bool   `json:"reachable"`
	Role           string `json:"role,omitempty"`
	Term           uint64 `json:"term,omitempty"`
	BaseIndex      uint64 `json:"base_index,omitempty"`
	CommitIndex    uint64 `json:"commit_index,omitempty"`
	AppliedIndex   uint64 `json:"applied_index,omitempty"`
	LocalReadReady bool   `json:"local_read_ready"`
	AdmissionReady bool   `json:"leader_admission_ready"`
	StatusProbeErr string `json:"status_probe_error,omitempty"`
	ClusterID      string `json:"cluster_id,omitempty"`
	ReportedNodeID string `json:"reported_node_id,omitempty"`
}

// ControlResponse is the bounded local IPC reply from the foreground supervisor.
type ControlResponse struct {
	OK          bool              `json:"ok"`
	Error       string            `json:"error,omitempty"`
	ErrorCode   string            `json:"error_code,omitempty"`
	ClusterID   string            `json:"cluster_id,omitempty"`
	Incarnation string            `json:"incarnation,omitempty"`
	LeaderNode  string            `json:"leader_node_id,omitempty"`
	LeaderAddr  string            `json:"leader_endpoint,omitempty"`
	LeaderTerm  uint64            `json:"leader_term,omitempty"`
	Ambiguous   bool              `json:"ambiguous,omitempty"`
	Nodes       []NodeRuntimeView `json:"nodes,omitempty"`
}

type controlMeta struct {
	Network     string `json:"network"` // "unix" or "tcp"
	Address     string `json:"address"`
	Token       string `json:"token"`
	Incarnation string `json:"incarnation"`
	ClusterID   string `json:"cluster_id"`
	PID         int    `json:"pid"` // Diagnostic only; never authorizes signaling.
}

func randomHexToken(nBytes int) (string, error) {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func handleIPCConn(conn net.Conn, expectedToken string, handler func(ControlRequest) ControlResponse) {
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	raw, err := io.ReadAll(io.LimitReader(conn, maxControlBodyBytes+1))
	if err != nil || len(raw) > maxControlBodyBytes {
		_ = json.NewEncoder(conn).Encode(ControlResponse{OK: false, ErrorCode: string(model.ErrInvalidCommand), Error: "control request too large or unreadable"})
		return
	}
	var req ControlRequest
	if err := config.DecodeStrictJSONObject(bytes.TrimSpace(raw), &req, model.ErrInvalidCommand, model.CategoryValidation); err != nil {
		_ = json.NewEncoder(conn).Encode(ControlResponse{OK: false, ErrorCode: string(model.ErrInvalidCommand), Error: "invalid control JSON: " + err.Error()})
		return
	}
	if expectedToken != "" && subtle.ConstantTimeCompare([]byte(req.Token), []byte(expectedToken)) != 1 {
		_ = json.NewEncoder(conn).Encode(ControlResponse{OK: false, ErrorCode: string(model.ErrInvalidConfig), Error: "unauthorized control token"})
		return
	}
	resp := handler(req)
	_ = json.NewEncoder(conn).Encode(resp)
}

func exchangeIPC(network, addr string, req ControlRequest, timeout time.Duration) (ControlResponse, error) {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	conn, err := net.DialTimeout(network, addr, timeout)
	if err != nil {
		return ControlResponse{}, model.WrapError(model.ErrNotFound, model.CategoryStorage, "control_ipc",
			"no active veritycluster supervisor reachable", err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(timeout))

	payload, err := json.Marshal(req)
	if err != nil {
		return ControlResponse{}, err
	}
	if _, err := conn.Write(payload); err != nil {
		return ControlResponse{}, err
	}
	if cw, ok := conn.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
	raw, err := io.ReadAll(io.LimitReader(conn, maxControlBodyBytes+1))
	if err != nil {
		return ControlResponse{}, err
	}
	var resp ControlResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return ControlResponse{}, model.WrapError(model.ErrCorruption, model.CategoryCorruption, "control_ipc", "malformed control response", err)
	}
	return resp, nil
}
