package raftstore_test

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raftstore"
)

func testClusterCfgForMarker(t *testing.T, root string, cidHex string) config.ClusterConfig {
	t.Helper()
	cfg := loadTestCluster(t)
	cid, err := model.ParseClusterID(cidHex)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ClusterID = cid
	for i := range cfg.Members {
		cfg.Members[i].DataDir = filepath.Join(root, cfg.Members[i].NodeID)
	}
	return cfg
}

func TestP08RTY08ClusterDigestAndAppSemanticsMarker(t *testing.T) {
	root := t.TempDir()
	cfg := testClusterCfgForMarker(t, root, "88888888-4444-4444-8888-000000000008")

	// Cluster-only digest in internal/config must match raftstore.ComputeVoterSetDigestFromConfig exactly.
	dCfg, err := config.ClusterIdentityDigest(cfg)
	if err != nil {
		t.Fatal(err)
	}
	dStore, err := raftstore.ComputeVoterSetDigestFromConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if dCfg != dStore {
		t.Fatalf("ClusterIdentityDigest mismatch: %x != %x", dCfg, dStore)
	}

	// Changing addresses/data dirs preserves cluster-only digest.
	cfgMoved := cfg
	cfgMoved.Members[0].PeerAddr = "127.0.0.1:9901"
	cfgMoved.Members[0].DataDir = filepath.Join(root, "moved-n1")
	dMoved, err := config.ClusterIdentityDigest(cfgMoved)
	if err != nil || dMoved != dCfg {
		t.Fatalf("address/dir change altered cluster-only digest: err=%v", err)
	}

	// Initialize legacy (unmarked) dir -> ValidateAppSemanticsMarker(8) must refuse without mutating.
	dirLegacy := filepath.Join(root, "legacy")
	st, err := raftstore.Init(dirLegacy, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.ValidateAppSemanticsMarker(raftstore.AppSemanticsEpoch8); err == nil {
		t.Fatalf("unmarked legacy directory must fail ValidateAppSemanticsMarker(8)")
	}
	if _, found, err := st.InspectAppSemanticsMarker(); err != nil || found {
		t.Fatalf("InspectAppSemanticsMarker legacy got found=%v err=%v", found, err)
	}
	_ = st.Close()

	// Initialize Phase 08 dir with explicit marker write.
	dirP08 := filepath.Join(root, "p08")
	st8, err := raftstore.Init(dirP08, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	idDig := st8.IdentityDigest()
	if idDig == dCfg {
		t.Fatalf("node-bound IdentityDigest must differ from cluster-only digest")
	}
	if err := st8.WriteAppSemanticsMarker(raftstore.AppSemanticsEpoch8); err != nil {
		t.Fatal(err)
	}
	m, err := st8.ValidateAppSemanticsMarker(raftstore.AppSemanticsEpoch8)
	if err != nil || m.Epoch != 8 || m.IdentityDigest != idDig {
		t.Fatalf("ValidateAppSemanticsMarker(8) failed: %+v err=%v", m, err)
	}
	_ = st8.Close()

	// Reopen and validate exact 64-byte marker layout + corruption refusal.
	markerPath := filepath.Join(dirP08, raftstore.AppSemanticsFileName)
	raw, err := os.ReadFile(markerPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) != 64 || string(raw[0:8]) != "VDBAPP01" || binary.BigEndian.Uint16(raw[8:10]) != 1 || binary.BigEndian.Uint16(raw[10:12]) != 8 {
		t.Fatalf("unexpected VDBAPP01 header: %x", raw[:16])
	}
	// Reject wrong epoch, wrong node/cluster digest, reserved bytes, bad CRC, bad len.
	var otherDig [32]byte
	otherDig[0] = 0x55
	for name, mut := range map[string]func([]byte){
		"bad_magic":    func(b []byte) { b[0] = 'X' },
		"bad_version":  func(b []byte) { binary.BigEndian.PutUint16(b[8:10], 2) },
		"bad_reserved": func(b []byte) { b[50] = 1 },
		"bad_crc":      func(b []byte) { b[63] ^= 0xff },
	} {
		cp := bytes.Clone(raw)
		mut(cp)
		if _, err := raftstore.DecodeAppSemanticsMarker(cp, idDig, 8); err == nil {
			t.Errorf("marker corruption %s unexpectedly succeeded", name)
		}
	}
	if _, err := raftstore.DecodeAppSemanticsMarker(raw[:63], idDig, 8); err == nil {
		t.Fatalf("short marker accepted")
	}
	if _, err := raftstore.DecodeAppSemanticsMarker(raw, otherDig, 8); err == nil {
		t.Fatalf("mismatched identity digest accepted")
	}
	if _, err := raftstore.DecodeAppSemanticsMarker(raw, idDig, 7); err == nil {
		t.Fatalf("mismatched expected epoch accepted")
	}

	// Corrupt marker on disk -> Open + Validate must fail closed.
	bad := bytes.Clone(raw)
	bad[63] ^= 0x01
	if err := os.WriteFile(markerPath, bad, 0o600); err != nil {
		t.Fatal(err)
	}
	stBad, _, err := raftstore.Open(dirP08, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stBad.Close() }()
	if _, err := stBad.ValidateAppSemanticsMarker(raftstore.AppSemanticsEpoch8); err == nil {
		t.Fatalf("corrupted app-semantics.bin on disk must fail closed")
	}
}
