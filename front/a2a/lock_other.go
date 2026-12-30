//go:build !unix

package a2a

import (
	"errors"
	"os"
)

func lockFile(*os.File) error {
	return errors.New("a FileStore takes a Unix system's file locks")
}

func unlockFile(*os.File) error { return nil }
