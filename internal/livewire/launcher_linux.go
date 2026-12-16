package livewire

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"golang.org/x/sys/unix"
)

// Each child gets its own local rendezvous. The publisher never inherits a
// listener, only one authorized connection and its local control channel.
func Socket(id string) *net.UnixAddr { return &net.UnixAddr{Net: "unix", Name: "@kuasar.live." + id} }

type Launch struct {
	Binary, Directory, ManifestConfig, ManifestKey, Root, Disk string
}

func Peer(c *net.UnixConn) (int, error) {
	raw, err := c.SyscallConn()
	if err != nil {
		return 0, err
	}
	var u *unix.Ucred
	var inner error
	if err = raw.Control(func(fd uintptr) { u, inner = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED) }); err != nil {
		return 0, err
	}
	if inner != nil || u == nil || u.Uid != uint32(os.Geteuid()) {
		return 0, ErrDenied
	}
	return int(u.Pid), nil
}

func Hello(c *net.UnixConn) (int, string, error) {
	pid, err := Peer(c)
	if err != nil {
		return 0, "", err
	}
	var raw [16]byte
	if _, err = io.ReadFull(c, raw[:]); err != nil {
		return 0, "", err
	}
	return pid, hex.EncodeToString(raw[:]), nil
}

// Transfer is the only descriptor delivery. The launcher consumes exactly
// one PREPARE type byte, leaving the length and selection on the same stream.
func Transfer(c *net.UnixConn, data *net.TCPConn, launch Launch, selection live.GateSelection, until time.Time) error {
	raw, err := json.Marshal(launch)
	if err != nil || len(raw) > 1<<20 {
		return ErrProtocol
	}
	defer clear(raw)
	if err = write(c, binary.BigEndian.AppendUint32(nil, uint32(len(raw)))); err != nil {
		return err
	}
	if err = write(c, raw); err != nil {
		return err
	}
	body, err := json.Marshal(selection)
	if err != nil {
		return err
	}
	frame, err := live.EncodeGate(live.GatePrepare, body, until)
	if err != nil {
		return err
	}
	file, err := data.File()
	if err != nil {
		return err
	}
	defer file.Close()
	rights := unix.UnixRights(int(file.Fd()))
	n, k, err := c.WriteMsgUnix(frame[:1], rights, nil)
	if err != nil {
		return err
	}
	if n != 1 || k != len(rights) {
		return io.ErrShortWrite
	}
	return write(c, frame[1:])
}

func receive(c *net.UnixConn) (Launch, *os.File, error) {
	var spec Launch
	var prefix [4]byte
	if _, err := io.ReadFull(c, prefix[:]); err != nil {
		return spec, nil, err
	}
	size := binary.BigEndian.Uint32(prefix[:])
	if size == 0 || size > 1<<20 {
		return spec, nil, ErrProtocol
	}
	raw := make([]byte, size)
	defer clear(raw)
	if _, err := io.ReadFull(c, raw); err != nil {
		return spec, nil, err
	}
	if json.Unmarshal(raw, &spec) != nil || !filepath.IsAbs(spec.Binary) || filepath.Base(spec.Binary) != "sandbox-ctl" || !filepath.IsAbs(spec.Directory) || spec.Root == "" {
		return spec, nil, ErrProtocol
	}
	var tag [1]byte
	aux := make([]byte, unix.CmsgSpace(4))
	n, k, flags, _, err := c.ReadMsgUnix(tag[:], aux)
	if err != nil {
		return spec, nil, err
	}
	messages, err := unix.ParseSocketControlMessage(aux[:k])
	if err != nil || len(messages) != 1 {
		return spec, nil, ErrProtocol
	}
	fds, err := unix.ParseUnixRights(&messages[0])
	if err != nil || len(fds) != 1 || n != 1 || tag[0] != byte(live.GatePrepare) || flags&unix.MSG_CTRUNC != 0 {
		for _, fd := range fds {
			_ = unix.Close(fd)
		}
		return spec, nil, ErrProtocol
	}
	return spec, os.NewFile(uintptr(fds[0]), "live-data"), nil
}

// The unit reserves slots 3 and 4 with /dev/null before the Go runtime
// starts. Never overwrite arbitrary descriptors in a running process:
// either one could be the network poller or its wakeup eventfd.
func checkPublisherSlots() error {
	var null unix.Stat_t
	if err := unix.Stat("/dev/null", &null); err != nil {
		return err
	}
	for fd := 3; fd <= 4; fd++ {
		var slot unix.Stat_t
		if err := unix.Fstat(fd, &slot); err != nil || slot.Dev != null.Dev || slot.Ino != null.Ino {
			return errors.New("Live publisher unit must reserve descriptors 3 and 4 with /dev/null")
		}
	}
	return nil
}

// ServeLauncher runs only inside the systemd publication unit. exec keeps
// MainPID and the systemd invocation stable through the handoff.
func ServeLauncher(args []string) error {
	if len(args) != 1 {
		return ErrProtocol
	}
	id, err := uuid.Parse(args[0])
	if err != nil || id.String() != args[0] {
		return ErrProtocol
	}
	invocation, err := hex.DecodeString(os.Getenv("INVOCATION_ID"))
	if err != nil || len(invocation) != 16 {
		return ErrDenied
	}
	if err := checkPublisherSlots(); err != nil {
		return err
	}
	c, err := net.DialUnix("unix", nil, Socket(args[0]))
	if err != nil {
		return err
	}
	defer c.Close()
	if _, err = Peer(c); err != nil {
		return err
	}
	if err = write(c, invocation); err != nil {
		return err
	}
	spec, file, err := receive(c)
	if err != nil {
		return err
	}
	defer file.Close()
	control, err := c.File()
	if err != nil {
		return err
	}
	defer control.Close()
	argv := []string{spec.Binary, "publish", "--live=fd:3", "--live-gate-fd=4", "--source-dir=" + spec.Directory}
	if spec.ManifestConfig != "" {
		argv = append(argv, "--manifest-config="+spec.ManifestConfig)
	}
	if spec.Disk != "" {
		argv = append(argv, "--disk="+spec.Disk)
	}
	argv = append(argv, "--", spec.Root)
	env := []string{}
	for _, item := range os.Environ() {
		if !strings.HasPrefix(item, manifest.CustomerKeyEnv+"=") && !strings.HasPrefix(item, "KUASAR_LIVE_PREPARE_TYPE=") {
			env = append(env, item)
		}
	}
	env = append(env, manifest.CustomerKeyEnv+"="+spec.ManifestKey, "KUASAR_LIVE_PREPARE_TYPE=1")
	// Both connections were acquired after checking the inherited slots.
	if err = unix.Dup3(int(file.Fd()), 3, 0); err != nil {
		return err
	}
	if err = unix.Dup3(int(control.Fd()), 4, 0); err != nil {
		return err
	}
	if err = unix.Exec(spec.Binary, argv, env); err != nil {
		return errors.New("cannot execute Live publisher")
	}
	return nil
}
