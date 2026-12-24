package clusterctl

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/fsutil"
	"veritydb/internal/model"
	"veritydb/internal/raftstore"
)

// WorkspaceState tracks crash-aware controller initialization progress.
// It is advisory operational metadata only — never consensus authority.
type WorkspaceState struct {
	LifecycleSchema    int               `json:"lifecycle_schema"`
	Phase              string            `json:"phase"` // "initializing" or "ready"
	ClusterID          string            `json:"cluster_id"`
	WorkspaceID        string            `json:"workspace_id"`
	PlanDigest         string            `json:"plan_digest_sha256"`
	MembersInitialized map[string]string `json:"members_initialized"` // node_id -> identity_digest hex
	UpdatedAtUTC       string            `json:"updated_at_utc"`
}

// InitResult summarizes explicit cluster workspace initialization.
type InitResult struct {
	WorkspaceDir   string `json:"workspace_dir"`
	ClusterID      string `json:"cluster_id"`
	WorkspaceID    string `json:"workspace_id"`
	PlanPath       string `json:"plan_path"`
	ClusterCfgPath string `json:"cluster_config_path"`
	Phase          string `json:"phase"`
	AlreadyReady   bool   `json:"already_ready"`
	Resumed        bool   `json:"resumed"`
	MembersReady   int    `json:"members_ready"`
}

func writeFileAtomic(fsys fsutil.FS, dir, name string, data []byte, perm os.FileMode) error {
	finalPath := filepath.Join(dir, name)
	tmpPath := finalPath + fmt.Sprintf(".%d.tmp", os.Getpid())
	_ = fsys.Remove(tmpPath)
	f, err := fsys.OpenFile(tmpPath, os.O_CREATE|os.O_EXCL|os.O_RDWR, perm)
	if err != nil {
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, name, "failed creating temp file", err)
	}
	if _, err := fsutil.WriteAll(f, data); err != nil {
		_ = f.Close()
		_ = fsys.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = fsys.Remove(tmpPath)
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, name, "failed syncing temp file", err)
	}
	if err := f.Close(); err != nil {
		_ = fsys.Remove(tmpPath)
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, name, "failed closing temp file", err)
	}
	if err := fsys.RenameReplace(tmpPath, finalPath); err != nil {
		_ = fsys.Remove(tmpPath)
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, name, "failed replacing file atomically", err)
	}
	return fsys.SyncDir(dir)
}

func loadWorkspaceState(wsAbs string) (WorkspaceState, error) {
	path := filepath.Join(wsAbs, StateFileName)
	info, err := os.Lstat(path)
	if err != nil {
		return WorkspaceState{}, err
	}
	if !info.Mode().IsRegular() || info.Size() > 64<<10 {
		return WorkspaceState{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, StateFileName,
			"workspace.json must be a bounded regular non-symlink file")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return WorkspaceState{}, err
	}
	if err := config.ValidateStrictJSONObject(raw, model.ErrCorruption, model.CategoryCorruption); err != nil {
		return WorkspaceState{}, err
	}
	var st WorkspaceState
	if err := json.Unmarshal(raw, &st); err != nil {
		return WorkspaceState{}, model.WrapError(model.ErrCorruption, model.CategoryCorruption, StateFileName, "malformed workspace.json", err)
	}
	return st, nil
}

func saveWorkspaceState(fsys fsutil.FS, wsAbs string, st WorkspaceState) error {
	st.UpdatedAtUTC = time.Now().UTC().Format(time.RFC3339Nano)
	raw, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(fsys, wsAbs, StateFileName, append(raw, '\n'), 0o600)
}

// InitWorkspace explicitly initializes a 3-member epoch-8 native workspace under a
// controller workspace lock (distinct from node data-dir locks). Never opens service
// listeners and never overwrites or resets non-empty/corrupt member directories.
func InitWorkspace(workspaceDir string, opts PlanOptions) (InitResult, error) {
	wsAbs, err := fsutil.CleanValidateDir(workspaceDir)
	if err != nil {
		return InitResult{}, err
	}
	fsys := fsutil.OSFS{}
	createdWS, err := fsys.EnsureDir(wsAbs, 0o700)
	if err != nil {
		return InitResult{}, err
	}
	lockPath := filepath.Join(wsAbs, LockFileName)
	lockHandle, err := fsys.AcquireLock(lockPath, true)
	if err != nil {
		return InitResult{}, err
	}
	defer func() { _ = lockHandle.Close() }()

	planPath := filepath.Join(wsAbs, PlanFileName)
	cfgPath := filepath.Join(wsAbs, ClusterConfigName)
	_, planStatErr := os.Lstat(planPath)
	planExists := planStatErr == nil

	var (
		p       Plan
		cfg     config.ClusterConfig
		st      WorkspaceState
		resumed bool
	)

	if planExists {
		if !opts.Resume {
			return InitResult{}, model.NewError(model.ErrAlreadyExists, model.CategoryStorage, "workspace",
				"workspace already contains plan.json (pass --resume to finish interrupted init or verify existing ready workspace)")
		}
		p, cfg, err = LoadPlan(wsAbs)
		if err != nil {
			return InitResult{}, err
		}
		st, err = loadWorkspaceState(wsAbs)
		if err != nil {
			if os.IsNotExist(err) {
				st = WorkspaceState{
					LifecycleSchema:    1,
					Phase:              "initializing",
					ClusterID:          p.ClusterID,
					WorkspaceID:        p.WorkspaceID,
					PlanDigest:         p.PlanDigest,
					MembersInitialized: map[string]string{},
				}
			} else {
				return InitResult{}, err
			}
		}
		if st.ClusterID != p.ClusterID || st.PlanDigest != p.PlanDigest {
			return InitResult{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "workspace.json",
				"workspace state disagrees with immutable plan.json")
		}
		if st.MembersInitialized == nil {
			st.MembersInitialized = map[string]string{}
		}
		resumed = true
		if st.Phase == "ready" {
			// Verify all 3 members read-only without rewriting anything.
			for _, m := range cfg.Members {
				if _, verr := raftstore.Verify(m.DataDir, cfg, m.NodeID, raftstore.Options{}); verr != nil {
					return InitResult{}, model.WrapError(model.ErrCorruption, model.CategoryCorruption, m.NodeID,
						"ready workspace failed read-only member verification", verr)
				}
			}
			return InitResult{
				WorkspaceDir:   wsAbs,
				ClusterID:      p.ClusterID,
				WorkspaceID:    p.WorkspaceID,
				PlanPath:       planPath,
				ClusterCfgPath: cfgPath,
				Phase:          "ready",
				AlreadyReady:   true,
				Resumed:        true,
				MembersReady:   3,
			}, nil
		}
	} else {
		// Fresh init: refuse unrelated non-empty directory contents!
		entries, err := fsys.ReadDirNames(wsAbs)
		if err != nil {
			return InitResult{}, err
		}
		for _, name := range entries {
			if name != LockFileName {
				return InitResult{}, model.FormatCodedError(model.ErrAlreadyExists, model.CategoryStorage, "workspace",
					"refusing fresh init on non-empty directory (found %q)", name)
			}
		}
		p, err = NewNativePlan(wsAbs, opts)
		if err != nil {
			return InitResult{}, err
		}
		cfg, err = ValidatePlan(wsAbs, p)
		if err != nil {
			return InitResult{}, err
		}
		if _, err := fsys.EnsureDir(filepath.Join(wsAbs, DataDirName), 0o700); err != nil {
			return InitResult{}, err
		}
		if _, err := fsys.EnsureDir(filepath.Join(wsAbs, LogsDirName), 0o700); err != nil {
			return InitResult{}, err
		}
		planBytes, err := json.MarshalIndent(p, "", "  ")
		if err != nil {
			return InitResult{}, err
		}
		if err := writeFileAtomic(fsys, wsAbs, PlanFileName, append(planBytes, '\n'), 0o600); err != nil {
			return InitResult{}, err
		}
		if err := writeFileAtomic(fsys, wsAbs, ClusterConfigName, ClusterConfigJSON(cfg), 0o600); err != nil {
			return InitResult{}, err
		}
		st = WorkspaceState{
			LifecycleSchema:    1,
			Phase:              "initializing",
			ClusterID:          p.ClusterID,
			WorkspaceID:        p.WorkspaceID,
			PlanDigest:         p.PlanDigest,
			MembersInitialized: map[string]string{},
		}
		if err := saveWorkspaceState(fsys, wsAbs, st); err != nil {
			return InitResult{}, err
		}
		if createdWS {
			_ = fsys.SyncDir(filepath.Dir(wsAbs))
		}
	}

	// Ensure canonical cluster.json matches plan before initializing members.
	if _, serr := os.Lstat(cfgPath); os.IsNotExist(serr) {
		if err := writeFileAtomic(fsys, wsAbs, ClusterConfigName, ClusterConfigJSON(cfg), 0o600); err != nil {
			return InitResult{}, err
		}
	}
	if _, err := fsys.EnsureDir(filepath.Join(wsAbs, DataDirName), 0o700); err != nil {
		return InitResult{}, err
	}
	if _, err := fsys.EnsureDir(filepath.Join(wsAbs, LogsDirName), 0o700); err != nil {
		return InitResult{}, err
	}

	for _, m := range cfg.Members {
		entries, derr := readDirIfExists(m.DataDir)
		if derr != nil {
			return InitResult{}, derr
		}
		if len(entries) > 0 {
			// Directory is non-empty: NEVER overwrite/reset. Only accept if it already passes
			// verified member checks for this exact plan/node!
			rep, verr := raftstore.Verify(m.DataDir, cfg, m.NodeID, raftstore.Options{})
			if verr != nil {
				return InitResult{}, model.WrapError(model.ErrCorruption, model.CategoryCorruption, m.NodeID,
					"member directory is non-empty and failed verification; refusing overwrite", verr)
			}
			st.MembersInitialized[m.NodeID] = rep.IdentityDigestHex
			if err := saveWorkspaceState(fsys, wsAbs, st); err != nil {
				return InitResult{}, err
			}
			continue
		}

		// Truly empty/new directory: invoke verified epoch-8 genesis initializer.
		store, ierr := raftstore.Init(m.DataDir, cfg, m.NodeID, raftstore.Options{})
		if ierr != nil {
			return InitResult{}, ierr
		}
		if merr := store.WriteAppSemanticsMarker(raftstore.AppSemanticsEpoch8); merr != nil {
			_ = store.Close()
			return InitResult{}, merr
		}
		idDig := store.IdentityDigest()
		if cerr := store.Close(); cerr != nil {
			return InitResult{}, cerr
		}
		st.MembersInitialized[m.NodeID] = hex.EncodeToString(idDig[:])
		if err := saveWorkspaceState(fsys, wsAbs, st); err != nil {
			return InitResult{}, err
		}
		if opts.OnInitStage != nil {
			if herr := opts.OnInitStage("after_member_" + m.NodeID); herr != nil {
				return InitResult{}, herr
			}
		}
	}

	if opts.OnInitStage != nil {
		if herr := opts.OnInitStage("before_ready_marker"); herr != nil {
			return InitResult{}, herr
		}
	}

	// Final read-only verification of all 3 initialized stores before marking workspace ready.
	for _, m := range cfg.Members {
		if _, verr := raftstore.Verify(m.DataDir, cfg, m.NodeID, raftstore.Options{}); verr != nil {
			return InitResult{}, model.WrapError(model.ErrCorruption, model.CategoryCorruption, m.NodeID,
				"post-init member verification failed", verr)
		}
	}
	st.Phase = "ready"
	if err := saveWorkspaceState(fsys, wsAbs, st); err != nil {
		return InitResult{}, err
	}

	return InitResult{
		WorkspaceDir:   wsAbs,
		ClusterID:      p.ClusterID,
		WorkspaceID:    p.WorkspaceID,
		PlanPath:       planPath,
		ClusterCfgPath: cfgPath,
		Phase:          "ready",
		Resumed:        resumed,
		MembersReady:   3,
	}, nil
}

func readDirIfExists(dir string) ([]string, error) {
	info, err := os.Lstat(dir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "data_dir", "failed stating member data_dir", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "data_dir", "member data_dir must be a real non-symlink directory")
	}
	des, err := os.ReadDir(dir)
	if err != nil {
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "data_dir", "failed reading member data_dir", err)
	}
	names := make([]string, len(des))
	for i, d := range des {
		names[i] = d.Name()
	}
	return names, nil
}
