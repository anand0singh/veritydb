//go:build linux && (arm64 || loong64 || riscv64 || s390x || mips64 || mips64le)

package journal

import "syscall"

const sysRenameat2 = syscall.SYS_RENAMEAT2
