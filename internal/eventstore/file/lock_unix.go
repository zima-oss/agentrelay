//go:build unix

package file

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// lockFile takes an exclusive, non-blocking flock on the open file.
// flock is advisory: it stops another agentrelay, not a text editor.
func lockFile(logFile *os.File) error {
	return syscall.Flock(int(logFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) // #nosec G115 -- a file descriptor fits in int
}

// syncDir fsyncs a directory, so a new file's name survives a power cut.
func syncDir(dir string) error {
	dirFile, err := os.Open(dir) //nolint:gosec // G304: the path comes from the operator's config
	if err != nil {
		return fmt.Errorf("eventstore: open dir: %w", err)
	}
	if err := dirFile.Sync(); err != nil {
		return errors.Join(fmt.Errorf("eventstore: fsync dir: %w", err), dirFile.Close())
	}
	return dirFile.Close()
}
