//go:build windows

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

var (
	kernel32                  = syscall.NewLazyDLL("kernel32.dll")
	procCreateFileW           = kernel32.NewProc("CreateFileW")
	procLockFileEx            = kernel32.NewProc("LockFileEx")
	procUnlockFileEx          = kernel32.NewProc("UnlockFileEx")
	procFlushFileBuffers      = kernel32.NewProc("FlushFileBuffers")
	procMoveFileExW           = kernel32.NewProc("MoveFileExW")
	errWindowsSharingViolated = syscall.Errno(32) // ERROR_SHARING_VIOLATION
	errWindowsLockViolated    = syscall.Errno(33) // ERROR_LOCK_VIOLATION
)

const (
	winLockfileExclusiveLock    uint32 = 0x00000002
	winLockfileFailImmediately  uint32 = 0x00000001
	winGenericWrite             uint32 = 0x40000000
	winGenericRead              uint32 = 0x80000000
	winFileShareRead            uint32 = 0x00000001
	winFileShareWrite           uint32 = 0x00000002
	winFileShareDelete          uint32 = 0x00000004
	winCreateNew                uint32 = 1
	winCreateAlways             uint32 = 2
	winOpenExisting             uint32 = 3
	winOpenAlways               uint32 = 4
	winTruncateExisting         uint32 = 5
	winFileAppendData           uint32 = 0x0004
	winSynchronize              uint32 = 0x00100000
	winFileAttrDirectory        uint32 = 0x00000010
	winFileAttrNormal           uint32 = 0x00000080
	winFileAttrReparsePoint     uint32 = 0x00000400
	winFileFlagBackupSemantics  uint32 = 0x02000000
	winFileFlagOpenReparsePoint uint32 = 0x00200000
	errWindowsFileExists               = syscall.Errno(80)  // ERROR_FILE_EXISTS
	errWindowsAlreadyExists            = syscall.Errno(183) // ERROR_ALREADY_EXISTS
)

type windowsLock struct {
	handle syscall.Handle
}

func (l *windowsLock) Close() error {
	if l == nil || l.handle == syscall.InvalidHandle || l.handle == 0 {
		return nil
	}
	h := l.handle
	l.handle = syscall.InvalidHandle
	var ov syscall.Overlapped
	r1, _, uerr := procUnlockFileEx.Call(uintptr(h), 0, 1, 0, uintptr(unsafe.Pointer(&ov)))
	cerr := syscall.CloseHandle(h)
	if r1 == 0 {
		return model.WrapError(model.ErrIO, model.CategoryStorage, "lock", "failed unlocking LOCK handle", uerr)
	}
	if cerr != nil {
		return model.WrapError(model.ErrIO, model.CategoryStorage, "lock", "failed closing LOCK handle", cerr)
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
	if vol := filepath.VolumeName(path); vol != "" && !filepath.IsAbs(path) {
		return false, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "dir", "drive-relative path prohibited")
	}
	info, err := os.Lstat(path)
	if err == nil {
		if info.Mode()&os.ModeSymlink != 0 || info.Mode()&os.ModeIrregular != 0 {
			return false, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "dir", "store directory must not be a symlink or reparse junction")
		}
		if !info.IsDir() {
			return false, model.NewError(model.ErrAlreadyExists, model.CategoryStorage, "dir", "store path exists and is not a directory")
		}
		if err := checkNoSymlinkParentsWin(path); err != nil {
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
	if pInfo.Mode()&os.ModeSymlink != 0 || pInfo.Mode()&os.ModeIrregular != 0 || !pInfo.IsDir() {
		return false, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "dir.parent", "parent must be a real non-symlink directory")
	}
	if err := checkNoSymlinkParentsWin(parent); err != nil {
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
	if vol := filepath.VolumeName(path); vol != "" && !filepath.IsAbs(path) {
		return model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "dir", "drive-relative path prohibited")
	}
	info, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return model.WrapError(model.ErrNotFound, model.CategoryStorage, "dir", "store directory does not exist", err)
		}
		return model.WrapError(model.ErrIO, model.CategoryStorage, "dir", "failed inspecting store directory", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || info.Mode()&os.ModeIrregular != 0 || !info.IsDir() {
		return model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "dir", "store directory must be a regular non-symlink directory")
	}
	return checkNoSymlinkParentsWin(path)
}

func checkNoSymlinkParentsWin(cleanPath string) error {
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
		if info.Mode()&os.ModeSymlink != 0 || info.Mode()&os.ModeIrregular != 0 || !info.IsDir() {
			return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "dir",
				"path component %q is a symlink/reparse point or non-directory (prohibited by local store policy)", cur)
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

func verifyRegularNonReparseHandle(h syscall.Handle, field string) error {
	var fi syscall.ByHandleFileInformation
	if err := syscall.GetFileInformationByHandle(h, &fi); err != nil {
		return model.WrapError(model.ErrIO, model.CategoryStorage, field, "failed inspecting opened file handle", err)
	}
	if fi.FileAttributes&(winFileAttrDirectory|winFileAttrReparsePoint) != 0 {
		return model.NewError(model.ErrInvalidConfig, model.CategoryConfig, field,
			"opened path must be a regular non-symlink, non-reparse file")
	}
	return nil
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

	p, err := syscall.UTF16PtrFromString(lockPath)
	if err != nil {
		return nil, model.WrapError(model.ErrInvalidConfig, model.CategoryConfig, "lock", "invalid LOCK path", err)
	}
	disp := winOpenExisting
	if allowCreate {
		disp = winOpenAlways
	}
	hRaw, _, callErr := procCreateFileW.Call(
		uintptr(unsafe.Pointer(p)),
		uintptr(winGenericRead|winGenericWrite),
		uintptr(winFileShareRead|winFileShareWrite),
		0,
		uintptr(disp),
		uintptr(winFileAttrNormal|winFileFlagOpenReparsePoint),
		0,
	)
	h := syscall.Handle(hRaw)
	if h == syscall.InvalidHandle {
		if errors.Is(callErr, syscall.ERROR_FILE_NOT_FOUND) || errors.Is(callErr, syscall.ERROR_PATH_NOT_FOUND) {
			return nil, model.WrapError(model.ErrNotFound, model.CategoryStorage, "lock", "LOCK file missing", callErr)
		}
		if errors.Is(callErr, errWindowsSharingViolated) {
			return nil, model.WrapError(model.ErrLocked, model.CategoryStorage, "lock", "store directory is locked by another open instance", callErr)
		}
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "lock", "failed opening LOCK handle", callErr)
	}
	if err := verifyRegularNonReparseHandle(h, "lock"); err != nil {
		_ = syscall.CloseHandle(h)
		return nil, err
	}

	var ov syscall.Overlapped
	r1, _, lerr := procLockFileEx.Call(
		uintptr(h),
		uintptr(winLockfileExclusiveLock|winLockfileFailImmediately),
		0,
		1,
		0,
		uintptr(unsafe.Pointer(&ov)),
	)
	if r1 == 0 {
		_ = syscall.CloseHandle(h)
		if errors.Is(lerr, errWindowsLockViolated) {
			return nil, model.WrapError(model.ErrLocked, model.CategoryStorage, "lock", "store directory is locked by another open instance", lerr)
		}
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "lock", "LockFileEx failed on LOCK", lerr)
	}
	return &windowsLock{handle: h}, nil
}

func (OSFS) OpenFile(path string, flag int, perm os.FileMode) (File, error) {
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || info.Mode()&os.ModeIrregular != 0 || !info.Mode().IsRegular() {
			return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "file", "file must be a regular non-symlink file")
		}
	} else if !os.IsNotExist(err) {
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "file", "failed inspecting file", err)
	}

	p, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, model.WrapError(model.ErrInvalidConfig, model.CategoryConfig, "file", "invalid file path", err)
	}

	var access uint32
	if flag&os.O_APPEND != 0 {
		if flag&os.O_RDWR != 0 {
			access = winGenericRead | winFileAppendData | winSynchronize
		} else {
			access = winFileAppendData | winSynchronize
		}
	} else {
		switch flag & (os.O_RDONLY | os.O_WRONLY | os.O_RDWR) {
		case os.O_WRONLY:
			access = winGenericWrite
		case os.O_RDWR:
			access = winGenericRead | winGenericWrite
		default:
			access = winGenericRead
		}
	}

	var disp uint32
	hasCreate := flag&os.O_CREATE != 0
	hasExcl := flag&os.O_EXCL != 0
	hasTrunc := flag&os.O_TRUNC != 0
	switch {
	case hasCreate && hasExcl:
		disp = winCreateNew
	case hasCreate && hasTrunc:
		disp = winCreateAlways
	case hasCreate:
		disp = winOpenAlways
	case hasTrunc:
		disp = winTruncateExisting
	default:
		disp = winOpenExisting
	}

	hRaw, _, callErr := procCreateFileW.Call(
		uintptr(unsafe.Pointer(p)),
		uintptr(access),
		uintptr(winFileShareRead|winFileShareWrite),
		0,
		uintptr(disp),
		uintptr(winFileAttrNormal|winFileFlagOpenReparsePoint),
		0,
	)
	h := syscall.Handle(hRaw)
	if h == syscall.InvalidHandle {
		if errors.Is(callErr, syscall.ERROR_FILE_NOT_FOUND) || errors.Is(callErr, syscall.ERROR_PATH_NOT_FOUND) {
			return nil, model.WrapError(model.ErrNotFound, model.CategoryStorage, "file", "file does not exist", callErr)
		}
		if errors.Is(callErr, errWindowsFileExists) || errors.Is(callErr, errWindowsAlreadyExists) {
			return nil, model.WrapError(model.ErrAlreadyExists, model.CategoryStorage, "file", "file already exists", callErr)
		}
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "file", "failed opening file", callErr)
	}
	if err := verifyRegularNonReparseHandle(h, "file"); err != nil {
		_ = syscall.CloseHandle(h)
		return nil, err
	}
	f := os.NewFile(uintptr(h), path)
	if f == nil {
		_ = syscall.CloseHandle(h)
		return nil, model.NewError(model.ErrIO, model.CategoryStorage, "file", "failed wrapping opened file handle")
	}
	info, statErr := f.Stat()
	if statErr != nil || !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "file", "opened path is not a regular file")
	}
	return f, nil
}

func (OSFS) RenameNoReplace(oldPath, newPath string) error {
	if _, err := os.Lstat(newPath); err == nil {
		return model.NewError(model.ErrAlreadyExists, model.CategoryStorage, "rename", "target file already exists")
	} else if !os.IsNotExist(err) {
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "rename", "failed checking target before rename", err)
	}
	oldP, err := syscall.UTF16PtrFromString(oldPath)
	if err != nil {
		return model.WrapError(model.ErrInvalidConfig, model.CategoryConfig, "rename", "invalid staging path", err)
	}
	newP, err := syscall.UTF16PtrFromString(newPath)
	if err != nil {
		return model.WrapError(model.ErrInvalidConfig, model.CategoryConfig, "rename", "invalid target path", err)
	}
	r1, _, moveErr := procMoveFileExW.Call(uintptr(unsafe.Pointer(oldP)), uintptr(unsafe.Pointer(newP)), 0)
	if r1 == 0 {
		if errors.Is(moveErr, syscall.ERROR_ALREADY_EXISTS) || errors.Is(moveErr, syscall.ERROR_FILE_EXISTS) {
			return model.WrapError(model.ErrAlreadyExists, model.CategoryStorage, "rename", "target file already exists", moveErr)
		}
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "rename", "atomic MoveFileExW failed", moveErr)
	}
	return nil
}

func (OSFS) RenameReplace(oldPath, newPath string) error {
	const winMovefileReplaceExisting = 0x1
	oldInfo, err := os.Lstat(oldPath)
	if err != nil {
		if os.IsNotExist(err) {
			return model.WrapError(model.ErrNotFound, model.CategoryStorage, "rename", "staging source missing", err)
		}
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "rename", "failed inspecting staging file", err)
	}
	if oldInfo.Mode()&os.ModeSymlink != 0 || oldInfo.Mode()&os.ModeIrregular != 0 || !oldInfo.Mode().IsRegular() {
		return model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "rename", "staging path must be a regular non-symlink file")
	}
	if newInfo, nerr := os.Lstat(newPath); nerr == nil {
		if newInfo.Mode()&os.ModeSymlink != 0 || newInfo.Mode()&os.ModeIrregular != 0 || !newInfo.Mode().IsRegular() {
			return model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "rename", "target path must be a regular non-symlink file")
		}
	} else if !os.IsNotExist(nerr) {
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "rename", "failed inspecting target before replace", nerr)
	}
	oldP, err := syscall.UTF16PtrFromString(oldPath)
	if err != nil {
		return model.WrapError(model.ErrInvalidConfig, model.CategoryConfig, "rename", "invalid staging path", err)
	}
	newP, err := syscall.UTF16PtrFromString(newPath)
	if err != nil {
		return model.WrapError(model.ErrInvalidConfig, model.CategoryConfig, "rename", "invalid target path", err)
	}
	r1, _, moveErr := procMoveFileExW.Call(uintptr(unsafe.Pointer(oldP)), uintptr(unsafe.Pointer(newP)), uintptr(winMovefileReplaceExisting))
	if r1 == 0 {
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "rename", "atomic MoveFileExW replace failed", moveErr)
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
	if info.Mode()&os.ModeSymlink != 0 || info.Mode()&os.ModeIrregular != 0 || !info.Mode().IsRegular() {
		return model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "remove", "refusing to remove symlink, reparse point, or non-regular path")
	}
	if err := os.Remove(path); err != nil {
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "remove", "failed removing regular file", err)
	}
	return nil
}

// SyncDir flushes NTFS directory metadata via CreateFileW(GENERIC_WRITE,
// FILE_FLAG_BACKUP_SEMANTICS) + FlushFileBuffers. Windows NTFS durability does not
// substitute for the authoritative Linux fsync(dirfd) gate.
func (OSFS) SyncDir(dirPath string) error {
	p, err := syscall.UTF16PtrFromString(dirPath)
	if err != nil {
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "sync_dir", "invalid directory path", err)
	}
	hRaw, _, callErr := procCreateFileW.Call(
		uintptr(unsafe.Pointer(p)),
		uintptr(winGenericWrite),
		uintptr(winFileShareRead|winFileShareWrite|winFileShareDelete),
		0,
		uintptr(winOpenExisting),
		uintptr(winFileFlagBackupSemantics),
		0,
	)
	h := syscall.Handle(hRaw)
	if h == syscall.InvalidHandle {
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "sync_dir", "failed opening directory handle for flush", callErr)
	}
	r1, _, ferr := procFlushFileBuffers.Call(uintptr(h))
	cerr := syscall.CloseHandle(h)
	if r1 == 0 {
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "sync_dir", "directory FlushFileBuffers failed", ferr)
	}
	if cerr != nil {
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "sync_dir", "closing directory handle after flush failed", cerr)
	}
	return nil
}
