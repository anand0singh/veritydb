// Package raftfix provides isolated, test-only subprocess fixture drivers,
// crash failpoints, and directional loopback HTTP proxies for Phase 06 integration
// tests. Production binaries (verityd) MUST NEVER import this package.
package raftfix

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"veritydb/internal/fsutil"
	"veritydb/pkg/protocol"
)

// ControlRequest defines one JSON command written to verityraftfixd stdin.
type ControlRequest struct {
	ID         int    `json:"id"`
	Op         string `json:"op"` // status, propose, transcript, digest, pause_consumer, resume_consumer, fail_consumer, arm_crash, arm_rsm_pause, release_rsm_pause, history_digest, diag_events, shutdown
	Key        string `json:"key,omitempty"`
	Val        string `json:"val,omitempty"`
	Seq        uint64 `json:"seq,omitempty"`
	Wait       bool   `json:"wait,omitempty"`
	TimeoutMS  int    `json:"timeout_ms,omitempty"`
	Index      uint64 `json:"index,omitempty"`
	Version    uint64 `json:"version,omitempty"`
	Point      string `json:"point,omitempty"` // before_log_sync_partial, before_log_sync, after_log_sync, after_hs_sync; or before_publish, after_publish_before_ack, before_response_write, before_snap_manifest_rename, before_snap_publish
	TargetPeer string `json:"target_peer,omitempty"`
	ChunkBytes int    `json:"chunk_bytes,omitempty"`
	Reclaim    bool   `json:"reclaim,omitempty"`
}

// ControlResponse defines one JSON reply emitted on verityraftfixd stdout.
type ControlResponse struct {
	ID      int        `json:"id,omitempty"`
	Type    string     `json:"type,omitempty"`
	OK      bool       `json:"ok"`
	Code    string     `json:"code,omitempty"`
	Error   string     `json:"error,omitempty"`
	Outcome string     `json:"outcome,omitempty"`
	Token   *TokenView `json:"token,omitempty"`
	Result  any        `json:"result,omitempty"`
	Digest  string     `json:"digest,omitempty"`
}

// TokenView exposes ProposalToken cleanly with base-10 uint64 strings.
type TokenView struct {
	Incarnation   protocol.Uint64String `json:"incarnation"`
	Term          protocol.Uint64String `json:"term"`
	Index         protocol.Uint64String `json:"index"`
	CommandSHA256 string                `json:"command_sha256"`
}

// FormatDigest256 returns lowercase hex SHA-256 of raw bytes.
func FormatDigest256(sum [32]byte) string {
	return hex.EncodeToString(sum[:])
}

// Sha256Hex computes SHA-256 hex over arbitrary slice.
func Sha256Hex(b []byte) string {
	return FormatDigest256(sha256.Sum256(b))
}

// CrashFS wraps fsutil.OSFS with dynamically armed abrupt subprocess os.Exit points
// strictly inside test fixture binaries.
type CrashFS struct {
	fsutil.OSFS
	mu       sync.Mutex
	armPoint string
	exitFn   func(int)
}

// NewCrashFS constructs a CrashFS backed by real OS files and syscalls.
func NewCrashFS() *CrashFS {
	return &CrashFS{exitFn: os.Exit}
}

// Arm configures the next triggered crash boundary. Empty string disarms.
func (c *CrashFS) Arm(point string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.armPoint = point
}

func (c *CrashFS) consumeArmed(want string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.armPoint != want {
		return false
	}
	c.armPoint = ""
	return true
}

func (c *CrashFS) OpenFile(path string, flag int, perm os.FileMode) (fsutil.File, error) {
	f, err := c.OSFS.OpenFile(path, flag, perm)
	if err != nil {
		return nil, err
	}
	return &crashFile{File: f, path: path, fs: c}, nil
}

func (c *CrashFS) SyncDir(dirPath string) error {
	if err := c.OSFS.SyncDir(dirPath); err != nil {
		return err
	}
	if c.consumeArmed("after_dir_sync") {
		c.exitFn(99)
	}
	return nil
}

type crashFile struct {
	fsutil.File
	path string
	fs   *CrashFS
}

func (f *crashFile) isActiveLog() bool {
	base := filepath.Base(f.path)
	return strings.HasPrefix(base, "raft-log-") && !strings.Contains(base, ".tmp")
}

func (f *crashFile) isHardStateTemp() bool {
	return strings.Contains(filepath.Base(f.path), "hardstate.bin.tmp")
}

func (f *crashFile) Write(p []byte) (int, error) {
	if f.isActiveLog() && len(p) > 10 && f.fs.consumeArmed("before_log_sync_partial") {
		_, _ = f.File.Write(p[:10])
		f.fs.exitFn(99)
	}
	return f.File.Write(p)
}

func (f *crashFile) Sync() error {
	if f.isActiveLog() && f.fs.consumeArmed("before_log_sync") {
		f.fs.exitFn(99)
	}
	if err := f.File.Sync(); err != nil {
		return err
	}
	if f.isActiveLog() && f.fs.consumeArmed("after_log_sync") {
		f.fs.exitFn(99)
	}
	if f.isHardStateTemp() && f.fs.consumeArmed("after_hs_sync") {
		f.fs.exitFn(99)
	}
	return nil
}
