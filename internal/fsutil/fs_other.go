//go:build !linux && !windows

package fsutil

import (
	"os"

	"veritydb/internal/model"
)

func (OSFS) Lstat(path string) (os.FileInfo, error) {
	return os.Lstat(path)
}

func (OSFS) EnsureDir(path string, perm os.FileMode) (bool, error) {
	return false, model.NewError(model.ErrNotImplemented, model.CategoryUnsupported, "platform",
		"durable local directory ownership and fsync are only implemented on linux and windows")
}

func (OSFS) OpenDirChecked(path string) error {
	return model.NewError(model.ErrNotImplemented, model.CategoryUnsupported, "platform",
		"durable local directory ownership is only implemented on linux and windows")
}

func (OSFS) ReadDirNames(dirPath string) ([]string, error) {
	return nil, model.NewError(model.ErrNotImplemented, model.CategoryUnsupported, "platform",
		"durable local directory ownership is only implemented on linux and windows")
}

func (OSFS) AcquireLock(lockPath string, allowCreate bool) (LockHandle, error) {
	return nil, model.NewError(model.ErrNotImplemented, model.CategoryUnsupported, "platform",
		"exclusive advisory file locks are only implemented on linux and windows")
}

func (OSFS) OpenFile(path string, flag int, perm os.FileMode) (File, error) {
	return nil, model.NewError(model.ErrNotImplemented, model.CategoryUnsupported, "platform",
		"durable store I/O is only implemented on linux and windows")
}

func (OSFS) RenameNoReplace(oldPath, newPath string) error {
	return model.NewError(model.ErrNotImplemented, model.CategoryUnsupported, "platform",
		"atomic no-replace install is only implemented on linux and windows")
}

func (OSFS) RenameReplace(oldPath, newPath string) error {
	return model.NewError(model.ErrNotImplemented, model.CategoryUnsupported, "platform",
		"atomic replace install is only implemented on linux and windows")
}

func (OSFS) Remove(path string) error {
	return model.NewError(model.ErrNotImplemented, model.CategoryUnsupported, "platform",
		"durable file removal is only implemented on linux and windows")
}

func (OSFS) SyncDir(dirPath string) error {
	return model.NewError(model.ErrNotImplemented, model.CategoryUnsupported, "platform",
		"directory fsync is only implemented on linux and windows")
}
