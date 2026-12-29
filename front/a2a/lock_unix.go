//go:build unix

package a2a

import (
	"errors"
	"os"
	"syscall"
)

// lockFile takes an exclusive lock on f, held until f is closed, or fails at
// once: with ErrStoreInUse when another open file holds one, and with the
// system's error otherwise, which a file system without locks gives.
func lockFile(f *os.File) error {
	err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return ErrStoreInUse
	}
	return err
}

// unlockFile lets go of the lock, which closing f does not while a process this
// one is starting still has the file.
func unlockFile(f *os.File) error { return syscall.Flock(int(f.Fd()), syscall.LOCK_UN) }
