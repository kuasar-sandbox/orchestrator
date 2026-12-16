package orch

import (
	"errors"
	"io"
	"os"
	"strconv"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

// The node has one default runtime. Disk-only Live tokens still carry
// its full file SHA-256, not the digest declared inside a bundle.
type liveRuntimeDigest struct {
	mu     sync.Mutex
	info   os.FileInfo
	digest string
	watch  *os.File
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

// Local runtime updates can preserve every stat field within a filesystem
// timestamp tick. Subscribe to the opened inode before reading. An event,
// overflow, invalid descriptor or missing watch all prohibit reuse.
func watchRuntime(f *os.File) *os.File {
	fd, err := unix.InotifyInit1(unix.IN_NONBLOCK | unix.IN_CLOEXEC)
	if err != nil {
		return nil
	}
	path := "/proc/self/fd/" + strconv.FormatUint(uint64(f.Fd()), 10)
	if _, err = unix.InotifyAddWatch(fd, path, unix.IN_MODIFY|unix.IN_ATTRIB|unix.IN_MOVE_SELF|unix.IN_DELETE_SELF|unix.IN_CLOSE_WRITE); err != nil {
		unix.Close(fd)
		return nil
	}
	return os.NewFile(uintptr(fd), "live-runtime-watch")
}

func (c *liveRuntimeDigest) unchanged() bool {
	if c.watch == nil {
		return false
	}
	fds := []unix.PollFd{{Fd: int32(c.watch.Fd()), Events: unix.POLLIN}}
	n, err := unix.Poll(fds, 0)
	return err == nil && n == 0
}

func (c *liveRuntimeDigest) reset() {
	if c.watch != nil {
		c.watch.Close()
	}
	c.info, c.watch, c.digest = nil, nil, ""
}

func (c *liveRuntimeDigest) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reset()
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
	if sameRuntimeRevision(c.info, info) && c.unchanged() {
		return c.digest, nil
	}
	c.reset()
	c.watch = watchRuntime(f)
	defer func() {
		if c.info == nil {
			c.reset()
		}
	}()
	digest, err := hash(f)
	if err != nil {
		return "", err
	}
	current, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if !sameRuntimeRevision(info, current) || c.watch != nil && !c.unchanged() {
		return "", errors.New("runtime changed while hashing")
	}
	// Without inotify, keep issuing full digests but never cache one.
	if c.watch != nil {
		c.info, c.digest = info, digest
	}
	return digest, nil
}
