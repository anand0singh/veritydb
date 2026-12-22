//go:build linux

package fsutil

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"unsafe"

	"veritydb/internal/model"
)

type linuxLock struct {
	f *os.File
}

func (l *linuxLock) Close() error {
	if l == nil || l.f == nil {
		return nil
	}
	f := l.f
	l.f = nil
	unlockErr := syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	closeErr := f.Close()
	if unlockErr != nil {
		return model.WrapError(model.ErrIO, model.CategoryStorage, "lock", "failed releasing flock", unlockErr)
	}
	if closeErr != nil {
		return model.WrapError(model.ErrIO, model.CategoryStorage, "lock", "failed closing lock file", closeErr)
	}
	return nil
}

func (OSFS) Lstat(path string) (os.FileInfo, error) {
	return os.Lstat(path)
}

func (fsys OSFS) EnsureDir(path string, perm os.FileMode) (bool, error) {
	if strings.TrimSpace(path) == "" {
		return false, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "dir", "directory path must not be empty")
	}
	info, err := os.Lstat(path)
	if err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return false, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "dir", "store directory must not be a symlink")
		}
		if !info.IsDir() {
			return false, model.NewError(model.ErrAlreadyExists, model.CategoryStorage, "dir", "store path exists and is not a directory")
		}
		if err := checkNoSymlinkParents(path); err != nil {
			return false, err
		}
		return false, nil
	}
	if !os.IsNotExist(err) {
		return false, model.WrapError(model.ErrIO, model.CategoryStorage, "dir", "failed inspecting store directory", err)
	}

	parent := filepath.Dir(path)
	pInfo, perr := os.Lstat(parent)
	if perr != nil {
		return false, model.WrapError(model.ErrNotFound, model.CategoryStorage, "dir.parent", "parent directory must already exist", perr)
	}
	if pInfo.Mode()&os.ModeSymlink != 0 || !pInfo.IsDir() {
		return false, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "dir.parent", "parent must be a real non-symlink directory")
	}
	if err := checkNoSymlinkParents(parent); err != nil {
		return false, err
	}

	if err := os.Mkdir(path, perm); err != nil {
		if os.IsExist(err) {
			return false, model.WrapError(model.ErrAlreadyExists, model.CategoryStorage, "dir", "store directory appeared concurrently", err)
		}
		return false, model.WrapError(model.ErrIO, model.CategoryStorage, "dir", "failed creating store directory", err)
	}
	if err := fsys.SyncDir(parent); err != nil {
		return true, err
	}
	return true, nil
}

func (OSFS) OpenDirChecked(path string) error {
	if strings.TrimSpace(path) == "" {
		return model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "dir", "directory path must not be empty")
	}
	info, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return model.WrapError(model.ErrNotFound, model.CategoryStorage, "dir", "store directory does not exist", err)
		}
		return model.WrapError(model.ErrIO, model.CategoryStorage, "dir", "failed inspecting store directory", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "dir", "store directory must be a regular non-symlink directory")
	}
	return checkNoSymlinkParents(path)
}

func checkNoSymlinkParents(cleanPath string) error {
	abs, err := filepath.Abs(cleanPath)
	if err != nil {
		return model.WrapError(model.ErrIO, model.CategoryStorage, "dir", "failed resolving path", err)
	}
	cur := abs
	for {
		info, err := os.Lstat(cur)
		if err != nil {
			return model.WrapError(model.ErrIO, model.CategoryStorage, "dir", "failed checking path component", err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "dir",
				"path component %q is a symlink (prohibited by local store policy)", cur)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return nil
}

func (OSFS) ReadDirNames(dirPath string) ([]string, error) {
	entries, err := os.ReadDir(dirPath)
	if err != nil {
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "dir", "failed listing store directory", err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names, nil
}

func (OSFS) AcquireLock(lockPath string, allowCreate bool) (LockHandle, error) {
	if info, err := os.Lstat(lockPath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "lock", "LOCK path must be a regular non-symlink file")
		}
	} else if !os.IsNotExist(err) {
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "lock", "failed inspecting LOCK file", err)
	} else if !allowCreate {
		return nil, model.WrapError(model.ErrNotFound, model.CategoryStorage, "lock", "missing LOCK file in existing directory", err)
	}

	flags := os.O_RDWR | syscall.O_NOFOLLOW
	if allowCreate {
		flags |= os.O_CREATE
	}
	f, err := os.OpenFile(lockPath, flags, 0o600)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, model.WrapError(model.ErrNotFound, model.CategoryStorage, "lock", "LOCK file missing", err)
		}
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "lock", "failed opening LOCK file", err)
	}
	info, statErr := f.Stat()
	if statErr != nil || !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "lock", "LOCK descriptor is not a regular file")
	}

	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, model.WrapError(model.ErrLocked, model.CategoryStorage, "lock", "store directory is locked by another open instance", err)
		}
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "lock", "flock failed on LOCK", err)
	}
	return &linuxLock{f: f}, nil
}

func (OSFS) OpenFile(path string, flag int, perm os.FileMode) (File, error) {
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "file", "file must be a regular non-symlink file")
		}
	} else if !os.IsNotExist(err) {
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "file", "failed inspecting file", err)
	}
	f, err := os.OpenFile(path, flag|syscall.O_NOFOLLOW, perm)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, model.WrapError(model.ErrNotFound, model.CategoryStorage, "file", "file does not exist", err)
		}
		if os.IsExist(err) {
			return nil, model.WrapError(model.ErrAlreadyExists, model.CategoryStorage, "file", "file already exists", err)
		}
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "file", "failed opening file", err)
	}
	info, statErr := f.Stat()
	if statErr != nil || !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "file", "opened path is not a regular file")
	}
	return f, nil
}

func (OSFS) RenameNoReplace(oldPath, newPath string) error {
	const renameNoreplace = 1
	oldPtr, err := syscall.BytePtrFromString(oldPath)
	if err != nil {
		return model.WrapError(model.ErrInvalidConfig, model.CategoryConfig, "rename", "invalid staging path", err)
	}
	newPtr, err := syscall.BytePtrFromString(newPath)
	if err != nil {
		return model.WrapError(model.ErrInvalidConfig, model.CategoryConfig, "rename", "invalid target path", err)
	}
	if sysRenameat2 >= 0 {
		atFdCwd := int(-100) // AT_FDCWD
		_, _, errno := syscall.Syscall6(uintptr(sysRenameat2),
			uintptr(atFdCwd), uintptr(unsafe.Pointer(oldPtr)),
			uintptr(atFdCwd), uintptr(unsafe.Pointer(newPtr)),
			uintptr(renameNoreplace), 0)
		if errno == 0 {
			return nil
		}
		if errno == syscall.EEXIST {
			return model.WrapError(model.ErrAlreadyExists, model.CategoryStorage, "rename", "target file already exists", errno)
		}
		if errno != syscall.ENOSYS && errno != syscall.EINVAL {
			return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "rename", "atomic renameat2 failed", errno)
		}
	}
	if _, lerr := os.Lstat(newPath); lerr == nil {
		return model.NewError(model.ErrAlreadyExists, model.CategoryStorage, "rename", "target file already exists")
	}
	if err := os.Rename(oldPath, newPath); err != nil {
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "rename", "atomic rename failed", err)
	}
	return nil
}

func (OSFS) RenameReplace(oldPath, newPath string) error {
	oldInfo, err := os.Lstat(oldPath)
	if err != nil {
		if os.IsNotExist(err) {
			return model.WrapError(model.ErrNotFound, model.CategoryStorage, "rename", "staging source missing", err)
		}
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "rename", "failed inspecting staging file", err)
	}
	if oldInfo.Mode()&os.ModeSymlink != 0 || !oldInfo.Mode().IsRegular() {
		return model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "rename", "staging path must be a regular non-symlink file")
	}
	if newInfo, nerr := os.Lstat(newPath); nerr == nil {
		if newInfo.Mode()&os.ModeSymlink != 0 || !newInfo.Mode().IsRegular() {
			return model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "rename", "target path must be a regular non-symlink file")
		}
	} else if !os.IsNotExist(nerr) {
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "rename", "failed checking target before replace", nerr)
	}
	if err := os.Rename(oldPath, newPath); err != nil {
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "rename", "atomic replace rename failed", err)
	}
	return nil
}

func (OSFS) Remove(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return model.WrapError(model.ErrNotFound, model.CategoryStorage, "remove", "target file missing", err)
		}
		return model.WrapError(model.ErrIO, model.CategoryStorage, "remove", "failed inspecting file before remove", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "remove", "refusing to remove symlink or non-regular path")
	}
	if err := os.Remove(path); err != nil {
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "remove", "failed removing regular file", err)
	}
	return nil
}

func (OSFS) SyncDir(dirPath string) error {
	d, err := os.OpenFile(dirPath, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "sync_dir", "failed opening directory for sync", err)
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "sync_dir", "directory fsync failed", syncErr)
	}
	if closeErr != nil {
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "sync_dir", "directory close after fsync failed", closeErr)
	}
	return nil
}
