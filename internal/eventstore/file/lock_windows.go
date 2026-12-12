//go:build windows

package file

import (
	"os"

	"golang.org/x/sys/windows"
)

// lockFile takes an exclusive lock with LockFileEx, failing at once if
// another process holds it. Windows byte-range locks are mandatory: a locked
// range blocks other handles' reads and writes. So the lock covers one byte
// far past any real data (the last possible offset), which no read or write
// ever touches, and works as a "this file is taken" flag.
func lockFile(logFile *os.File) error {
	overlapped := windows.Overlapped{Offset: ^uint32(0), OffsetHigh: ^uint32(0)}
	return windows.LockFileEx(windows.Handle(logFile.Fd()),
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &overlapped)
}

// syncDir does nothing on Windows: NTFS has no directory fsync (opening a
// directory for it fails), and file metadata is journaled by the file system.
func syncDir(string) error { return nil }
