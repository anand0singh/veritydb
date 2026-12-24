//go:build windows

package clusterctl

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"time"

	"veritydb/internal/fsutil"
	"veritydb/internal/model"
)

func listenControl(wsAbs, clusterID, incarnation string) (net.Listener, string, func(), error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, "", nil, model.WrapError(model.ErrIO, model.CategoryStorage, "control_ipc", "failed binding loopback control socket", err)
	}
	tok, err := randomHexToken(32)
	if err != nil {
		_ = ln.Close()
		return nil, "", nil, err
	}
	meta := controlMeta{
		Network:     "tcp",
		Address:     ln.Addr().String(),
		Token:       tok,
		Incarnation: incarnation,
		ClusterID:   clusterID,
		PID:         os.Getpid(),
	}
	raw, _ := json.MarshalIndent(meta, "", "  ")
	if err := writeFileAtomic(fsutil.OSFS{}, wsAbs, ControlFileName, append(raw, '\n'), 0o600); err != nil {
		_ = ln.Close()
		return nil, "", nil, err
	}
	cleanup := func() {
		_ = ln.Close()
		_ = os.Remove(filepath.Join(wsAbs, ControlFileName))
	}
	return ln, tok, cleanup, nil
}

// SendControl delivers one authenticated request to the active workspace supervisor.
func SendControl(workspaceDir string, req ControlRequest, timeout time.Duration) (ControlResponse, error) {
	wsAbs, err := fsutil.CleanValidateDir(workspaceDir)
	if err != nil {
		return ControlResponse{}, err
	}
	raw, err := os.ReadFile(filepath.Join(wsAbs, ControlFileName))
	if err != nil {
		return ControlResponse{}, model.WrapError(model.ErrNotFound, model.CategoryStorage, ControlFileName,
			"no active supervisor control metadata found", err)
	}
	var meta controlMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return ControlResponse{}, err
	}
	req.Token = meta.Token
	return exchangeIPC(meta.Network, meta.Address, req, timeout)
}
