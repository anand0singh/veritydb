//go:build linux && !amd64 && !386 && !arm && !arm64 && !loong64 && !riscv64 && !s390x && !mips64 && !mips64le

package journal

const sysRenameat2 = -1
