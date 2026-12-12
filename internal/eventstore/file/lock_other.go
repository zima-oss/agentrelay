//go:build !unix && !windows

package file

import "os"

// lockFile is a no-op where the OS offers no lock agentrelay uses (wasm,
// plan9): nothing stops a second process there. Supported targets are the
// unix family and Windows.
func lockFile(*os.File) error { return nil }

func syncDir(string) error { return nil }
