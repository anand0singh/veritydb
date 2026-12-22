package testkit

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/storage/journal"
)

// DiskOp records a modeled filesystem operation in execution order.
type DiskOp struct {
	Kind   string
	Path   string
	Offset int64
	Length int
	Err    error
}

// WriteBehavior customizes a single Write call on ModeledFS.
type WriteBehavior struct {
	MaxBytes   int   // If > 0, limits written bytes in this call (short write)
	ExactN     *int  // Optional override returned byte count (e.g. impossible count or 0)
	Err        error // Optional error returned
	WriteFirst bool  // If true, mutates visible bytes up to MaxBytes before returning Err
}

// ReadBehavior customizes a single Read call on ModeledFS.
type ReadBehavior struct {
	MaxBytes int
	ExactN   *int
	Err      error
}

// SyncBehavior customizes a single File.Sync call.
type SyncBehavior struct {
	StabilizeBeforeErr bool  // If true, stable = visible BEFORE returning Err (P02-IO-04)
	Err                error // Error returned
}

type modeledFileData struct {
	visible    []byte
	stable     []byte
	symlink    bool
	nonRegular bool
}

type modeledDirData struct {
	visibleChildren map[string]bool
	stableChildren  map[string]bool
	visibleInodes   map[string]*modeledFileData
	stableInodes    map[string]*modeledFileData
	symlink         bool
	nonDir          bool
}

type modeledFileInfo struct {
	name string
	size int64
	mode os.FileMode
}

func (fi modeledFileInfo) Name() string       { return fi.name }
func (fi modeledFileInfo) Size() int64        { return fi.size }
func (fi modeledFileInfo) Mode() os.FileMode  { return fi.mode }
func (fi modeledFileInfo) ModTime() time.Time { return time.Time{} }
func (fi modeledFileInfo) IsDir() bool        { return fi.mode.IsDir() }
func (fi modeledFileInfo) Sys() any           { return nil }

// ModeledFS is a thread-safe, in-memory simulated filesystem separating volatile
// page-cache bytes and directory entries from synchronized durable state.
// Used exclusively in tests to verify sync barriers, partial writes, and crashes.
type ModeledFS struct {
	mu    sync.Mutex
	dirs  map[string]*modeledDirData
	files map[string]*modeledFileData
	locks map[string]*modeledLockHandle
	trace []DiskOp

	// Programmable per-operation hooks / fault injectors (consumed in FIFO order if queued)
	EnsureDirErrs               []error
	AcquireLockErrs             []error
	OpenFileHooks               map[string][]error // path or "*" -> errors
	RenameErrs                  []error
	RenameReplaceErrs           []error
	RemoveErrs                  []error
	PromotePendingRenameOnCrash bool               // Models directory entry becoming durable before explicit SyncDir completes
	SyncDirHooks                map[string][]error // dir or "*" -> errors
	WriteQueue                  []WriteBehavior
	ReadQueue                   []ReadBehavior
	SyncQueue                   []SyncBehavior
	TruncateErrs                []error
	StatErrs                    []error
	CloseErrs                   []error
	OnSyncBlock                 func() // Optional deterministic channel barrier inside File.Sync
}

// NewModeledFS initializes a modeled filesystem.
func NewModeledFS() *ModeledFS {
	m := &ModeledFS{
		dirs:          make(map[string]*modeledDirData),
		files:         make(map[string]*modeledFileData),
		locks:         make(map[string]*modeledLockHandle),
		OpenFileHooks: make(map[string][]error),
		SyncDirHooks:  make(map[string][]error),
	}
	return m
}

func modeledAbs(p string) string {
	if p == "*" {
		return "*"
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return filepath.Clean(p)
	}
	return filepath.Clean(abs)
}

// AddSyncDirErr queues an error for SyncDir on dir (normalized consistently).
func (m *ModeledFS) AddSyncDirErr(dir string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := modeledAbs(dir)
	m.SyncDirHooks[k] = append(m.SyncDirHooks[k], err)
}

// AddOpenFileErr queues an error for OpenFile on path (or "*" for any path).
func (m *ModeledFS) AddOpenFileErr(path string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := modeledAbs(path)
	m.OpenFileHooks[k] = append(m.OpenFileHooks[k], err)
}

// SeedRootDir initializes a preexisting durable parent directory in ModeledFS.
func (m *ModeledFS) SeedRootDir(dir string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureSeededParentsLocked(modeledAbs(dir))
}

func (m *ModeledFS) ensureSeededParentsLocked(dir string) {
	if _, ok := m.dirs[dir]; !ok {
		m.dirs[dir] = &modeledDirData{
			visibleChildren: make(map[string]bool),
			stableChildren:  make(map[string]bool),
			visibleInodes:   make(map[string]*modeledFileData),
			stableInodes:    make(map[string]*modeledFileData),
		}
	}
	parent := filepath.Dir(dir)
	if parent != dir {
		m.ensureSeededParentsLocked(parent)
		base := filepath.Base(dir)
		m.dirs[parent].visibleChildren[base] = true
		m.dirs[parent].stableChildren[base] = true
	}
}

// MarkSymlink configures path as a symlink for negative path-safety tests.
func (m *ModeledFS) MarkSymlink(path string, isDir bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	clean := modeledAbs(path)
	parent := filepath.Dir(clean)
	if parent != clean {
		m.ensureSeededParentsLocked(parent)
		m.dirs[parent].visibleChildren[filepath.Base(clean)] = true
		m.dirs[parent].stableChildren[filepath.Base(clean)] = true
	}
	if isDir {
		m.dirs[clean] = &modeledDirData{
			visibleChildren: make(map[string]bool),
			stableChildren:  make(map[string]bool),
			visibleInodes:   make(map[string]*modeledFileData),
			stableInodes:    make(map[string]*modeledFileData),
			symlink:         true,
		}
	} else {
		f := &modeledFileData{symlink: true}
		m.files[clean] = f
		if parent != clean {
			base := filepath.Base(clean)
			m.dirs[parent].visibleInodes[base] = f
			m.dirs[parent].stableInodes[base] = f
		}
	}
}

// PutRawStableFile directly installs durable file bytes in ModeledFS for fixture tests.
func (m *ModeledFS) PutRawStableFile(path string, data []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	clean := modeledAbs(path)
	parent := filepath.Dir(clean)
	m.ensureSeededParentsLocked(parent)
	base := filepath.Base(clean)
	vis := make([]byte, len(data))
	stb := make([]byte, len(data))
	copy(vis, data)
	copy(stb, data)
	f := &modeledFileData{visible: vis, stable: stb}
	m.dirs[parent].visibleChildren[base] = true
	m.dirs[parent].stableChildren[base] = true
	m.dirs[parent].visibleInodes[base] = f
	m.dirs[parent].stableInodes[base] = f
	m.files[clean] = f
}

// VisibleBytes returns a copy of current visible bytes at path.
func (m *ModeledFS) VisibleBytes(path string) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	f, ok := m.files[modeledAbs(path)]
	if !ok {
		return nil, false
	}
	out := make([]byte, len(f.visible))
	copy(out, f.visible)
	return out, true
}

// StableBytes returns a copy of current synchronized durable bytes at path.
func (m *ModeledFS) StableBytes(path string) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	f, ok := m.files[modeledAbs(path)]
	if !ok {
		return nil, false
	}
	out := make([]byte, len(f.stable))
	copy(out, f.stable)
	return out, true
}

// TraceOps returns a snapshot of recorded disk operations.
func (m *ModeledFS) TraceOps() []DiskOp {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]DiskOp, len(m.trace))
	copy(out, m.trace)
	return out
}

// ClearTrace resets the recorded trace slice.
func (m *ModeledFS) ClearTrace() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.trace = nil
}

// CrashPowerLoss discards all unsynchronized file bytes and unsynchronized directory
// entries, releases all locks, and leaves only stable state intact. When
// PromotePendingRenameOnCrash is set, unsynced visible directory entries (preserving
// only already-synced file bytes) are promoted to model directory-metadata journal replay.
func (m *ModeledFS) CrashPowerLoss() {
	m.mu.Lock()
	defer m.mu.Unlock()
	newFiles := make(map[string]*modeledFileData, len(m.files))
	for dirPath, d := range m.dirs {
		if m.PromotePendingRenameOnCrash {
			d.stableChildren = make(map[string]bool, len(d.visibleChildren))
			for k, v := range d.visibleChildren {
				d.stableChildren[k] = v
			}
			d.stableInodes = make(map[string]*modeledFileData, len(d.visibleInodes))
			for k, f := range d.visibleInodes {
				d.stableInodes[k] = f
			}
		} else {
			d.visibleChildren = make(map[string]bool, len(d.stableChildren))
			for k, v := range d.stableChildren {
				d.visibleChildren[k] = v
			}
			d.visibleInodes = make(map[string]*modeledFileData, len(d.stableInodes))
			for k, f := range d.stableInodes {
				d.visibleInodes[k] = f
			}
		}
		for name, f := range d.visibleInodes {
			if f == nil || !d.visibleChildren[name] {
				continue
			}
			cp := make([]byte, len(f.stable))
			copy(cp, f.stable)
			f.visible = cp
			newFiles[filepath.Join(dirPath, name)] = f
		}
	}
	m.files = newFiles
	for k, lh := range m.locks {
		lh.released = true
		delete(m.locks, k)
	}
}

func (m *ModeledFS) record(op DiskOp) {
	m.trace = append(m.trace, op)
}

func popErr(q *[]error) (error, bool) {
	if len(*q) == 0 {
		return nil, false
	}
	err := (*q)[0]
	*q = (*q)[1:]
	return err, true
}

func popMapErr(mp map[string][]error, path string) (error, bool) {
	for _, key := range []string{path, "*"} {
		if q := mp[key]; len(q) > 0 {
			err := q[0]
			mp[key] = q[1:]
			return err, true
		}
	}
	return nil, false
}

func (m *ModeledFS) Lstat(path string) (os.FileInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	clean := modeledAbs(path)
	if d, ok := m.dirs[clean]; ok {
		mode := os.ModeDir | 0o700
		if d.symlink {
			mode = os.ModeSymlink
		}
		return modeledFileInfo{name: filepath.Base(clean), mode: mode}, nil
	}
	if f, ok := m.files[clean]; ok {
		mode := os.FileMode(0o600)
		if f.symlink {
			mode = os.ModeSymlink
		} else if f.nonRegular {
			mode = os.ModeNamedPipe
		}
		return modeledFileInfo{name: filepath.Base(clean), size: int64(len(f.visible)), mode: mode}, nil
	}
	return nil, os.ErrNotExist
}

func (m *ModeledFS) EnsureDir(path string, perm os.FileMode) (bool, error) {
	m.mu.Lock()
	clean := modeledAbs(path)
	if err, ok := popErr(&m.EnsureDirErrs); ok && err != nil {
		m.record(DiskOp{Kind: "EnsureDir", Path: clean, Err: err})
		m.mu.Unlock()
		return false, err
	}
	if err := m.checkNoSymlinkAncestorsLocked(filepath.Dir(clean)); err != nil {
		m.record(DiskOp{Kind: "EnsureDir", Path: clean, Err: err})
		m.mu.Unlock()
		return false, err
	}
	if d, ok := m.dirs[clean]; ok {
		if d.symlink {
			err := model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "dir", "symlink directory")
			m.record(DiskOp{Kind: "EnsureDir", Path: clean, Err: err})
			m.mu.Unlock()
			return false, err
		}
		m.record(DiskOp{Kind: "EnsureDir", Path: clean})
		m.mu.Unlock()
		return false, nil
	}
	if _, ok := m.files[clean]; ok {
		err := model.NewError(model.ErrAlreadyExists, model.CategoryStorage, "dir", "path exists as file")
		m.record(DiskOp{Kind: "EnsureDir", Path: clean, Err: err})
		m.mu.Unlock()
		return false, err
	}
	parent := filepath.Dir(clean)
	pd, ok := m.dirs[parent]
	if !ok {
		err := model.NewError(model.ErrNotFound, model.CategoryStorage, "dir.parent", "parent directory missing")
		m.record(DiskOp{Kind: "EnsureDir", Path: clean, Err: err})
		m.mu.Unlock()
		return false, err
	}
	if pd.symlink {
		err := model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "dir.parent", "parent is symlink")
		m.record(DiskOp{Kind: "EnsureDir", Path: clean, Err: err})
		m.mu.Unlock()
		return false, err
	}
	m.dirs[clean] = &modeledDirData{
		visibleChildren: make(map[string]bool),
		stableChildren:  make(map[string]bool),
		visibleInodes:   make(map[string]*modeledFileData),
		stableInodes:    make(map[string]*modeledFileData),
	}
	pd.visibleChildren[filepath.Base(clean)] = true
	m.record(DiskOp{Kind: "EnsureDir", Path: clean})
	m.mu.Unlock()

	if err := m.SyncDir(parent); err != nil {
		return true, err
	}
	return true, nil
}

func (m *ModeledFS) OpenDirChecked(path string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	clean := modeledAbs(path)
	if err := m.checkNoSymlinkAncestorsLocked(filepath.Dir(clean)); err != nil {
		m.record(DiskOp{Kind: "OpenDirChecked", Path: clean, Err: err})
		return err
	}
	d, ok := m.dirs[clean]
	if !ok {
		if _, f := m.files[clean]; f {
			err := model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "dir", "path is not a directory")
			m.record(DiskOp{Kind: "OpenDirChecked", Path: clean, Err: err})
			return err
		}
		err := model.NewError(model.ErrNotFound, model.CategoryStorage, "dir", "directory does not exist")
		m.record(DiskOp{Kind: "OpenDirChecked", Path: clean, Err: err})
		return err
	}
	if d.symlink || d.nonDir {
		err := model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "dir", "directory symlink prohibited")
		m.record(DiskOp{Kind: "OpenDirChecked", Path: clean, Err: err})
		return err
	}
	m.record(DiskOp{Kind: "OpenDirChecked", Path: clean})
	return nil
}

func (m *ModeledFS) checkNoSymlinkAncestorsLocked(dir string) error {
	cur := dir
	for {
		if d, ok := m.dirs[cur]; ok && d.symlink {
			return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "dir",
				"ancestor %q is a symlink", cur)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return nil
		}
		cur = parent
	}
}

func (m *ModeledFS) ReadDirNames(dirPath string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	clean := modeledAbs(dirPath)
	d, ok := m.dirs[clean]
	if !ok {
		return nil, model.NewError(model.ErrNotFound, model.CategoryStorage, "dir", "missing directory")
	}
	names := make([]string, 0, len(d.visibleChildren))
	for name, present := range d.visibleChildren {
		if present {
			names = append(names, name)
		}
	}
	m.record(DiskOp{Kind: "ReadDirNames", Path: clean})
	return names, nil
}

type modeledLockHandle struct {
	fs       *ModeledFS
	path     string
	released bool
}

func (l *modeledLockHandle) Close() error {
	l.fs.mu.Lock()
	defer l.fs.mu.Unlock()
	if l.released {
		return nil
	}
	l.released = true
	if cur, ok := l.fs.locks[l.path]; ok && cur == l {
		delete(l.fs.locks, l.path)
	}
	l.fs.record(DiskOp{Kind: "ReleaseLock", Path: l.path})
	return nil
}

func (m *ModeledFS) AcquireLock(lockPath string, allowCreate bool) (journal.LockHandle, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	clean := modeledAbs(lockPath)
	if err, ok := popErr(&m.AcquireLockErrs); ok && err != nil {
		m.record(DiskOp{Kind: "AcquireLock", Path: clean, Err: err})
		return nil, err
	}
	parent := filepath.Dir(clean)
	if pd, pok := m.dirs[parent]; !pok || pd.symlink {
		err := model.NewError(model.ErrNotFound, model.CategoryStorage, "lock", "parent directory missing or symlink")
		m.record(DiskOp{Kind: "AcquireLock", Path: clean, Err: err})
		return nil, err
	}
	if f, ok := m.files[clean]; ok {
		if f.symlink || f.nonRegular {
			err := model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "lock", "LOCK symlink prohibited")
			m.record(DiskOp{Kind: "AcquireLock", Path: clean, Err: err})
			return nil, err
		}
	} else if !allowCreate {
		err := model.NewError(model.ErrNotFound, model.CategoryStorage, "lock", "LOCK file missing")
		m.record(DiskOp{Kind: "AcquireLock", Path: clean, Err: err})
		return nil, err
	} else {
		parent := filepath.Dir(clean)
		pd, pok := m.dirs[parent]
		if !pok {
			return nil, model.NewError(model.ErrNotFound, model.CategoryStorage, "lock", "parent directory missing")
		}
		base := filepath.Base(clean)
		f := &modeledFileData{}
		pd.visibleChildren[base] = true
		if pd.visibleInodes != nil {
			pd.visibleInodes[base] = f
		}
		m.files[clean] = f
	}

	if _, held := m.locks[clean]; held {
		err := model.NewError(model.ErrLocked, model.CategoryStorage, "lock", "LOCK already held")
		m.record(DiskOp{Kind: "AcquireLock", Path: clean, Err: err})
		return nil, err
	}
	lh := &modeledLockHandle{fs: m, path: clean}
	m.locks[clean] = lh
	m.record(DiskOp{Kind: "AcquireLock", Path: clean})
	return lh, nil
}

type modeledFileHandle struct {
	fs     *ModeledFS
	path   string
	offset int64
	flags  int
	closed bool
}

func (m *ModeledFS) OpenFile(path string, flag int, perm os.FileMode) (journal.File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	clean := modeledAbs(path)
	if err, ok := popMapErr(m.OpenFileHooks, clean); ok && err != nil {
		m.record(DiskOp{Kind: "OpenFile", Path: clean, Err: err})
		return nil, err
	}
	f, exists := m.files[clean]
	if exists {
		if f.symlink || f.nonRegular {
			err := model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "file", "file symlink/non-regular prohibited")
			m.record(DiskOp{Kind: "OpenFile", Path: clean, Err: err})
			return nil, err
		}
		if flag&os.O_EXCL != 0 && flag&os.O_CREATE != 0 {
			err := model.NewError(model.ErrAlreadyExists, model.CategoryStorage, "file", "file already exists")
			m.record(DiskOp{Kind: "OpenFile", Path: clean, Err: err})
			return nil, err
		}
	} else {
		if flag&os.O_CREATE == 0 {
			err := model.NewError(model.ErrNotFound, model.CategoryStorage, "file", "file not found")
			m.record(DiskOp{Kind: "OpenFile", Path: clean, Err: err})
			return nil, err
		}
		parent := filepath.Dir(clean)
		pd, pok := m.dirs[parent]
		if !pok {
			return nil, model.NewError(model.ErrNotFound, model.CategoryStorage, "file", "parent missing")
		}
		base := filepath.Base(clean)
		f := &modeledFileData{}
		pd.visibleChildren[base] = true
		if pd.visibleInodes != nil {
			pd.visibleInodes[base] = f
		}
		m.files[clean] = f
	}
	m.record(DiskOp{Kind: "OpenFile", Path: clean})
	return &modeledFileHandle{fs: m, path: clean, flags: flag}, nil
}

func (m *ModeledFS) RenameNoReplace(oldPath, newPath string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	oldClean := modeledAbs(oldPath)
	newClean := modeledAbs(newPath)
	if err, ok := popErr(&m.RenameErrs); ok && err != nil {
		m.record(DiskOp{Kind: "RenameNoReplace", Path: newClean, Err: err})
		return err
	}
	if _, exists := m.files[newClean]; exists {
		err := model.NewError(model.ErrAlreadyExists, model.CategoryStorage, "rename", "target already exists")
		m.record(DiskOp{Kind: "RenameNoReplace", Path: newClean, Err: err})
		return err
	}
	f, ok := m.files[oldClean]
	if !ok {
		err := model.NewError(model.ErrNotFound, model.CategoryStorage, "rename", "staging source missing")
		m.record(DiskOp{Kind: "RenameNoReplace", Path: newClean, Err: err})
		return err
	}
	oldParent := filepath.Dir(oldClean)
	newParent := filepath.Dir(newClean)
	if pd, pok := m.dirs[oldParent]; pok {
		delete(pd.visibleChildren, filepath.Base(oldClean))
		delete(pd.visibleInodes, filepath.Base(oldClean))
	}
	if pd, pok := m.dirs[newParent]; pok {
		pd.visibleChildren[filepath.Base(newClean)] = true
		if pd.visibleInodes == nil {
			pd.visibleInodes = make(map[string]*modeledFileData)
		}
		pd.visibleInodes[filepath.Base(newClean)] = f
	}
	m.files[newClean] = f
	delete(m.files, oldClean)
	m.record(DiskOp{Kind: "RenameNoReplace", Path: newClean})
	return nil
}

func (m *ModeledFS) RenameReplace(oldPath, newPath string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	oldClean := modeledAbs(oldPath)
	newClean := modeledAbs(newPath)
	if err, ok := popErr(&m.RenameReplaceErrs); ok && err != nil {
		m.record(DiskOp{Kind: "RenameReplace", Path: newClean, Err: err})
		return err
	}
	if d, isDir := m.dirs[newClean]; isDir && d != nil {
		err := model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "rename", "target is a directory")
		m.record(DiskOp{Kind: "RenameReplace", Path: newClean, Err: err})
		return err
	}
	if target, exists := m.files[newClean]; exists && (target.symlink || target.nonRegular) {
		err := model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "rename", "target is symlink or non-regular")
		m.record(DiskOp{Kind: "RenameReplace", Path: newClean, Err: err})
		return err
	}
	f, ok := m.files[oldClean]
	if !ok {
		err := model.NewError(model.ErrNotFound, model.CategoryStorage, "rename", "staging source missing")
		m.record(DiskOp{Kind: "RenameReplace", Path: newClean, Err: err})
		return err
	}
	if f.symlink || f.nonRegular {
		err := model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "rename", "source is symlink or non-regular")
		m.record(DiskOp{Kind: "RenameReplace", Path: newClean, Err: err})
		return err
	}
	oldParent := filepath.Dir(oldClean)
	newParent := filepath.Dir(newClean)
	if pd, pok := m.dirs[oldParent]; pok {
		delete(pd.visibleChildren, filepath.Base(oldClean))
		delete(pd.visibleInodes, filepath.Base(oldClean))
	}
	if pd, pok := m.dirs[newParent]; pok {
		pd.visibleChildren[filepath.Base(newClean)] = true
		if pd.visibleInodes == nil {
			pd.visibleInodes = make(map[string]*modeledFileData)
		}
		pd.visibleInodes[filepath.Base(newClean)] = f
	}
	m.files[newClean] = f
	delete(m.files, oldClean)
	m.record(DiskOp{Kind: "RenameReplace", Path: newClean})
	return nil
}

func (m *ModeledFS) Remove(path string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	clean := modeledAbs(path)
	if err, ok := popErr(&m.RemoveErrs); ok && err != nil {
		m.record(DiskOp{Kind: "Remove", Path: clean, Err: err})
		return err
	}
	if d, isDir := m.dirs[clean]; isDir && d != nil {
		err := model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "remove", "refusing to remove directory")
		m.record(DiskOp{Kind: "Remove", Path: clean, Err: err})
		return err
	}
	f, exists := m.files[clean]
	if !exists {
		err := model.NewError(model.ErrNotFound, model.CategoryStorage, "remove", "target file missing")
		m.record(DiskOp{Kind: "Remove", Path: clean, Err: err})
		return err
	}
	if f.symlink || f.nonRegular {
		err := model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "remove", "refusing to remove symlink or non-regular file")
		m.record(DiskOp{Kind: "Remove", Path: clean, Err: err})
		return err
	}
	parent := filepath.Dir(clean)
	if pd, pok := m.dirs[parent]; pok {
		delete(pd.visibleChildren, filepath.Base(clean))
		delete(pd.visibleInodes, filepath.Base(clean))
	}
	delete(m.files, clean)
	m.record(DiskOp{Kind: "Remove", Path: clean})
	return nil
}

func (m *ModeledFS) SyncDir(dirPath string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	clean := modeledAbs(dirPath)
	if err, ok := popMapErr(m.SyncDirHooks, clean); ok && err != nil {
		m.record(DiskOp{Kind: "SyncDir", Path: clean, Err: err})
		return err
	}
	d, ok := m.dirs[clean]
	if !ok {
		return model.NewError(model.ErrNotFound, model.CategoryStorage, "sync_dir", "missing directory")
	}
	stb := make(map[string]bool, len(d.visibleChildren))
	for k, v := range d.visibleChildren {
		stb[k] = v
	}
	d.stableChildren = stb
	stbInodes := make(map[string]*modeledFileData, len(d.visibleInodes))
	for k, v := range d.visibleInodes {
		stbInodes[k] = v
	}
	d.stableInodes = stbInodes
	m.record(DiskOp{Kind: "SyncDir", Path: clean})
	return nil
}

func (fh *modeledFileHandle) Read(p []byte) (int, error) {
	fh.fs.mu.Lock()
	defer fh.fs.mu.Unlock()
	if fh.closed {
		return 0, os.ErrClosed
	}
	f, ok := fh.fs.files[fh.path]
	if !ok {
		return 0, os.ErrNotExist
	}
	var rb *ReadBehavior
	if len(fh.fs.ReadQueue) > 0 {
		v := fh.fs.ReadQueue[0]
		fh.fs.ReadQueue = fh.fs.ReadQueue[1:]
		rb = &v
	}
	if rb != nil && rb.ExactN != nil {
		fh.fs.record(DiskOp{Kind: "Read", Path: fh.path, Offset: fh.offset, Length: *rb.ExactN, Err: rb.Err})
		if *rb.ExactN > 0 && *rb.ExactN <= len(p) && fh.offset < int64(len(f.visible)) {
			avail := len(f.visible) - int(fh.offset)
			cp := *rb.ExactN
			if cp > avail {
				cp = avail
			}
			copy(p[:cp], f.visible[fh.offset:fh.offset+int64(cp)])
			fh.offset += int64(cp)
		}
		return *rb.ExactN, rb.Err
	}
	if rb != nil && rb.Err != nil && rb.MaxBytes == 0 {
		fh.fs.record(DiskOp{Kind: "Read", Path: fh.path, Offset: fh.offset, Err: rb.Err})
		return 0, rb.Err
	}

	if fh.offset >= int64(len(f.visible)) {
		return 0, io.EOF
	}
	avail := len(f.visible) - int(fh.offset)
	n := len(p)
	if n > avail {
		n = avail
	}
	if rb != nil && rb.MaxBytes > 0 && n > rb.MaxBytes {
		n = rb.MaxBytes
	}
	copy(p[:n], f.visible[fh.offset:fh.offset+int64(n)])
	fh.offset += int64(n)
	var retErr error
	if rb != nil && rb.Err != nil {
		retErr = rb.Err
	}
	fh.fs.record(DiskOp{Kind: "Read", Path: fh.path, Offset: fh.offset - int64(n), Length: n, Err: retErr})
	return n, retErr
}

func (fh *modeledFileHandle) Write(p []byte) (int, error) {
	fh.fs.mu.Lock()
	defer fh.fs.mu.Unlock()
	if fh.closed {
		return 0, os.ErrClosed
	}
	if fh.flags&(os.O_WRONLY|os.O_RDWR) == 0 {
		return 0, model.NewError(model.ErrIO, model.CategoryStorage, "write", "file opened read-only")
	}
	f, ok := fh.fs.files[fh.path]
	if !ok {
		return 0, os.ErrNotExist
	}

	var wb *WriteBehavior
	if len(fh.fs.WriteQueue) > 0 {
		v := fh.fs.WriteQueue[0]
		fh.fs.WriteQueue = fh.fs.WriteQueue[1:]
		wb = &v
	}

	if wb != nil && wb.ExactN != nil {
		if wb.WriteFirst && *wb.ExactN > 0 && *wb.ExactN <= len(p) {
			fh.writeBytesLocked(f, p[:*wb.ExactN])
		}
		fh.fs.record(DiskOp{Kind: "Write", Path: fh.path, Offset: fh.offset, Length: *wb.ExactN, Err: wb.Err})
		return *wb.ExactN, wb.Err
	}

	toWrite := len(p)
	if wb != nil && wb.MaxBytes > 0 && toWrite > wb.MaxBytes {
		toWrite = wb.MaxBytes
	}
	if wb != nil && wb.Err != nil && !wb.WriteFirst {
		fh.fs.record(DiskOp{Kind: "Write", Path: fh.path, Offset: fh.offset, Length: 0, Err: wb.Err})
		return 0, wb.Err
	}

	startOff := fh.offset
	fh.writeBytesLocked(f, p[:toWrite])
	var retErr error
	if wb != nil {
		retErr = wb.Err
	}
	fh.fs.record(DiskOp{Kind: "Write", Path: fh.path, Offset: startOff, Length: toWrite, Err: retErr})
	return toWrite, retErr
}

func (fh *modeledFileHandle) writeBytesLocked(f *modeledFileData, data []byte) {
	end := int(fh.offset) + len(data)
	if end > len(f.visible) {
		grown := make([]byte, end)
		copy(grown, f.visible)
		f.visible = grown
	}
	copy(f.visible[fh.offset:end], data)
	fh.offset = int64(end)
}

func (fh *modeledFileHandle) Sync() error {
	fh.fs.mu.Lock()
	blockFn := fh.fs.OnSyncBlock
	fh.fs.mu.Unlock()
	if blockFn != nil {
		blockFn()
	}

	fh.fs.mu.Lock()
	defer fh.fs.mu.Unlock()
	if fh.closed {
		return os.ErrClosed
	}
	f, ok := fh.fs.files[fh.path]
	if !ok {
		return os.ErrNotExist
	}

	var sb *SyncBehavior
	if len(fh.fs.SyncQueue) > 0 {
		v := fh.fs.SyncQueue[0]
		fh.fs.SyncQueue = fh.fs.SyncQueue[1:]
		sb = &v
	}
	if sb != nil && sb.Err != nil {
		if sb.StabilizeBeforeErr {
			cp := make([]byte, len(f.visible))
			copy(cp, f.visible)
			f.stable = cp
		}
		fh.fs.record(DiskOp{Kind: "Sync", Path: fh.path, Err: sb.Err})
		return sb.Err
	}

	cp := make([]byte, len(f.visible))
	copy(cp, f.visible)
	f.stable = cp
	fh.fs.record(DiskOp{Kind: "Sync", Path: fh.path, Length: len(cp)})
	return nil
}

func (fh *modeledFileHandle) Truncate(size int64) error {
	fh.fs.mu.Lock()
	defer fh.fs.mu.Unlock()
	if fh.closed {
		return os.ErrClosed
	}
	if err, ok := popErr(&fh.fs.TruncateErrs); ok && err != nil {
		fh.fs.record(DiskOp{Kind: "Truncate", Path: fh.path, Offset: size, Err: err})
		return err
	}
	f, ok := fh.fs.files[fh.path]
	if !ok {
		return os.ErrNotExist
	}
	if size < 0 {
		return errors.New("negative truncate size")
	}
	if int(size) <= len(f.visible) {
		f.visible = append([]byte(nil), f.visible[:size]...)
	} else {
		grown := make([]byte, size)
		copy(grown, f.visible)
		f.visible = grown
	}
	fh.fs.record(DiskOp{Kind: "Truncate", Path: fh.path, Offset: size})
	return nil
}

func (fh *modeledFileHandle) Seek(offset int64, whence int) (int64, error) {
	fh.fs.mu.Lock()
	defer fh.fs.mu.Unlock()
	if fh.closed {
		return 0, os.ErrClosed
	}
	f, ok := fh.fs.files[fh.path]
	if !ok {
		return 0, os.ErrNotExist
	}
	var target int64
	switch whence {
	case io.SeekStart:
		target = offset
	case io.SeekCurrent:
		target = fh.offset + offset
	case io.SeekEnd:
		target = int64(len(f.visible)) + offset
	default:
		return 0, errors.New("invalid whence")
	}
	if target < 0 {
		return 0, errors.New("negative seek offset")
	}
	fh.offset = target
	return target, nil
}

func (fh *modeledFileHandle) Stat() (os.FileInfo, error) {
	fh.fs.mu.Lock()
	defer fh.fs.mu.Unlock()
	if fh.closed {
		return nil, os.ErrClosed
	}
	if err, ok := popErr(&fh.fs.StatErrs); ok && err != nil {
		return nil, err
	}
	f, ok := fh.fs.files[fh.path]
	if !ok {
		return nil, os.ErrNotExist
	}
	return modeledFileInfo{
		name: filepath.Base(fh.path),
		size: int64(len(f.visible)),
		mode: 0o600,
	}, nil
}

func (fh *modeledFileHandle) Close() error {
	fh.fs.mu.Lock()
	defer fh.fs.mu.Unlock()
	if fh.closed {
		return nil
	}
	fh.closed = true
	if err, ok := popErr(&fh.fs.CloseErrs); ok && err != nil {
		fh.fs.record(DiskOp{Kind: "Close", Path: fh.path, Err: err})
		return err
	}
	fh.fs.record(DiskOp{Kind: "Close", Path: fh.path})
	return nil
}

// Helper for verifying substring ordering in traces.
func HasSubsequence(ops []DiskOp, kinds ...string) bool {
	idx := 0
	for _, op := range ops {
		opTag := op.Kind
		if strings.HasSuffix(op.Path, "local.wal.init") {
			opTag += ":init"
		} else if strings.HasSuffix(op.Path, "local.wal") {
			opTag += ":wal"
		} else if strings.HasSuffix(op.Path, "LOCK") {
			opTag += ":lock"
		}
		if op.Kind == kinds[idx] || opTag == kinds[idx] {
			idx++
			if idx == len(kinds) {
				return true
			}
		}
	}
	return false
}
