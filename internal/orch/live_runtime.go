package orch

import (
	"errors"
	"io"
	"os"
	"sync"
	"syscall"
)

// The node has one default runtime. Disk-only Live tokens still carry
// its full file SHA-256, not the digest declared inside a bundle.
type liveRuntimeDigest struct {
	mu     sync.Mutex
	info   os.FileInfo
	digest string
}

func sameRuntimeRevision(a, b os.FileInfo) bool {
	if a == nil || !os.SameFile(a, b) || a.Size() != b.Size() || !a.ModTime().Equal(b.ModTime()) {
		return false
	}
	// Replacing a file or restoring its mtime after writing it must miss.
	x, xok := a.Sys().(*syscall.Stat_t)
	y, yok := b.Sys().(*syscall.Stat_t)
	return xok && yok && x.Ctim == y.Ctim
}

func (c *liveRuntimeDigest) sum(path string, hash func(io.Reader) (string, error)) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Open even on a hit: a missing or unreadable runtime is still an error.
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", errors.New("runtime must be a regular file")
	}
	if sameRuntimeRevision(c.info, info) {
		return c.digest, nil
	}
	digest, err := hash(f)
	if err != nil {
		return "", err
	}
	current, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if !sameRuntimeRevision(info, current) {
		return "", errors.New("runtime changed while hashing")
	}
	c.info, c.digest = info, digest
	return digest, nil
}
