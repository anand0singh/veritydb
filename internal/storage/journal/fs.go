package journal

import (
	"io"
	"os"

	"veritydb/internal/model"
)

// File abstracts the minimal file descriptor operations needed by LocalStore
// so both production OS files and modeled crash/fault test disks use identical logic.
type File interface {
	Read(p []byte) (int, error)
	Write(p []byte) (int, error)
	Sync() error
	Truncate(size int64) error
	Seek(offset int64, whence int) (int64, error)
	Stat() (os.FileInfo, error)
	Close() error
}

// LockHandle represents an acquired exclusive directory ownership lock.
type LockHandle interface {
	Close() error
}

// FS abstracts OS directory, lock, atomic install, and file operations.
type FS interface {
	// Lstat checks metadata without following symlinks.
	Lstat(path string) (os.FileInfo, error)
	// EnsureDir checks an existing regular directory or creates only the final
	// leaf directory beneath an existing non-symlink parent. Returns created=true
	// if it created the leaf directory.
	EnsureDir(path string, perm os.FileMode) (created bool, err error)
	// OpenDirChecked verifies path exists as a non-symlink directory.
	OpenDirChecked(path string) error
	// ReadDirNames returns entry names in dirPath without following symlinks.
	ReadDirNames(dirPath string) ([]string, error)
	// AcquireLock opens lockPath (creating only if allowCreate is true) and acquires
	// a non-blocking exclusive OS lock. Returns ErrLocked if already held.
	AcquireLock(lockPath string, allowCreate bool) (LockHandle, error)
	// OpenFile opens a regular non-symlink file with the given os flags/perm.
	OpenFile(path string, flag int, perm os.FileMode) (File, error)
	// RenameNoReplace installs oldPath as newPath atomically without overwriting newPath.
	RenameNoReplace(oldPath, newPath string) error
	// RenameReplace atomically replaces newPath (if it exists as a regular file) with oldPath.
	RenameReplace(oldPath, newPath string) error
	// SyncDir flushes directory entries to durable storage.
	SyncDir(dirPath string) error
}

// OSFS implements FS using real OS syscalls and platform-specific lock/sync files.
type OSFS struct{}

// WriteAll writes all bytes in data to f, advancing across positive short writes,
// rejecting zero-progress loops, impossible return counts, and any error.
func WriteAll(f File, data []byte) (int, error) {
	if f == nil {
		return 0, model.NewError(model.ErrStorageFailure, model.CategoryStorage, "write", "nil file handle")
	}
	written := 0
	zeroWrites := 0
	for written < len(data) {
		n, err := f.Write(data[written:])
		if n < 0 || n > len(data)-written {
			return written, model.FormatCodedError(model.ErrStorageFailure, model.CategoryStorage, "write",
				"file Write returned impossible count %d for remaining %d", n, len(data)-written)
		}
		written += n
		if err != nil {
			return written, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "write",
				"journal write failed", err)
		}
		if n == 0 {
			zeroWrites++
			if zeroWrites > 8 {
				return written, model.NewError(model.ErrStorageFailure, model.CategoryStorage, "write",
					"file Write made zero progress without error")
			}
		} else {
			zeroWrites = 0
		}
	}
	return written, nil
}

// ReadSeekReset seeks f to offset 0 before scanning.
func ReadSeekReset(f File) error {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return model.WrapError(model.ErrIO, model.CategoryStorage, "seek", "failed seeking journal to start", err)
	}
	return nil
}
