package journal

import (
	"veritydb/internal/fsutil"
)

// File aliases fsutil.File for Phase 02-04 journal compatibility.
type File = fsutil.File

// LockHandle aliases fsutil.LockHandle for Phase 02-04 journal compatibility.
type LockHandle = fsutil.LockHandle

// FS aliases fsutil.FS for Phase 02-04 journal compatibility.
type FS = fsutil.FS

// OSFS aliases fsutil.OSFS for Phase 02-04 journal compatibility.
type OSFS = fsutil.OSFS

// WriteAll writes all bytes in data cleanly through File.
var WriteAll = fsutil.WriteAll

// ReadSeekReset seeks f to offset 0 before scanning.
var ReadSeekReset = fsutil.ReadSeekReset
