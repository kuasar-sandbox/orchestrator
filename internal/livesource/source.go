// Package livesource defines the authenticated routing and projection metadata
// shared by node admission, migration tokens and workspace resolution.
package livesource

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
)

var ErrInvalid = errors.New("invalid Live source")

type Route struct {
	ExportID  string `json:"liveExportID"`
	Address   string `json:"liveAdvertisedAddr"`
	ExpiresAt int64  `json:"liveExpiresAt,omitempty"`
}
type Source struct {
	Route
	Refs           []string `json:"liveRefs,omitempty"`
	SandboxIndexes []int    `json:"sandboxLiveIndexes,omitempty"`
	DiskName       string   `json:"diskName,omitempty"`
	// Positions in SandboxRefs, never in the memory inventory. Only whole
	// migration tokens need these to bootstrap an ordinary single-disk export.
	WorkspaceIndexes map[string][]int `json:"workspaceLiveIndexes,omitempty"`
}

func Authority(raw string) (string, uint16, error) {
	host, port, e := net.SplitHostPort(raw)
	n, err := strconv.ParseUint(port, 10, 16)
	if e != nil || err != nil || n == 0 || strconv.Itoa(int(n)) != port || len(host) == 0 || len(host) > 253 || net.JoinHostPort(host, port) != raw {
		return "", 0, ErrInvalid
	}
	if ip, e := netip.ParseAddr(host); e == nil {
		if ip.String() != host || ip.Zone() != "" || ip.IsUnspecified() || ip.IsMulticast() {
			return "", 0, ErrInvalid
		}
	} else {
		if strings.Trim(host, "0123456789.") == "" {
			return "", 0, ErrInvalid
		}
		for _, name := range strings.Split(host, ".") {
			if len(name) == 0 || len(name) > 63 || name[0] == '-' || name[len(name)-1] == '-' {
				return "", 0, ErrInvalid
			}
			for _, c := range name {
				if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
					return "", 0, ErrInvalid
				}
			}
		}
	}
	return host, uint16(n), nil
}

func (r Route) Validate() error {
	id, err := uuid.Parse(r.ExportID)
	if err != nil || id.String() != r.ExportID || id.Version() != 4 || id.Variant() != uuid.RFC4122 || r.ExpiresAt < 0 {
		return ErrInvalid
	}
	_, _, err = Authority(r.Address)
	return err
}

func (r Route) Expired(now int64) bool { return r.ExpiresAt != 0 && r.ExpiresAt <= now }

func Object(raw string) (manifest.Ref, error) {
	ref, err := manifest.ParseRef(raw)
	if err != nil || ref.Scheme != manifest.RefSchemeLive || ref.Source != "" || ref.String() != raw {
		return manifest.Ref{}, ErrInvalid
	}
	if _, err = manifest.ParseLiveObjectID(ref.Path); err != nil {
		return manifest.Ref{}, ErrInvalid
	}
	return ref, nil
}

func ValidDiskName(name string) bool {
	return strings.TrimSpace(name) != "" && !strings.ContainsRune(name, 0) && utf8.ValidString(name)
}

func (s Source) Validate() error {
	if s.Route.Validate() != nil || len(s.Refs) == 0 || !slices.IsSorted(s.Refs) {
		return ErrInvalid
	}
	seen := map[string]bool{}
	for _, raw := range s.Refs {
		ref, err := Object(raw)
		if err != nil || !ref.Runtime.IsZero() || seen[ref.Path] {
			return ErrInvalid
		}
		seen[ref.Path] = true
	}
	prev := -1
	for _, i := range s.SandboxIndexes {
		if i <= prev || i >= len(s.Refs) {
			return ErrInvalid
		}
		prev = i
	}
	if s.DiskName != "" && (!ValidDiskName(s.DiskName) || s.SandboxIndexes != nil || s.WorkspaceIndexes != nil) {
		return ErrInvalid
	}
	return nil
}

func (s Source) SandboxRefs() []string {
	if len(s.SandboxIndexes) == 0 {
		return s.Refs
	}
	out := make([]string, len(s.SandboxIndexes))
	for i, j := range s.SandboxIndexes {
		out[i] = s.Refs[j]
	}
	return out
}

func (s Source) CheckRoots(snapshot, sandbox, digest string) error {
	if s.Validate() != nil || s.DiskName != "" {
		return ErrInvalid
	}
	e, err := Object(sandbox)
	if err != nil || !e.Runtime.IsZero() || !slices.Contains(s.SandboxRefs(), sandbox) {
		return ErrInvalid
	}
	members := s.SandboxRefs()
	for name, indexes := range s.WorkspaceIndexes {
		if !ValidDiskName(name) || len(indexes) == 0 {
			return ErrInvalid
		}
		prev := -1
		for _, i := range indexes {
			if i <= prev || i >= len(members) || members[i] == sandbox {
				return ErrInvalid
			}
			prev = i
		}
	}
	if snapshot == "" {
		if s.SandboxIndexes != nil {
			return ErrInvalid
		}
		return nil
	}
	root, err := Object(snapshot)
	if err != nil || root.Runtime.IsZero() || root.Runtime.Digest != digest || len(s.SandboxIndexes) == 0 || !slices.Contains(s.Refs, root.Service().String()) || slices.Contains(s.SandboxRefs(), root.Service().String()) {
		return ErrInvalid
	}
	return nil
}

const Prefix = "L1."

func (r Route) Locator(runtime manifest.RuntimeIdentity) (string, error) {
	if r.Validate() != nil || runtime.Validate() != nil {
		return "", ErrInvalid
	}
	host, port, _ := Authority(r.Address)
	id, _ := uuid.Parse(r.ExportID)
	buf := append([]byte{byte(len(host))}, host...)
	buf = binary.BigEndian.AppendUint16(buf, port)
	buf = append(buf, id[:]...)
	buf = binary.BigEndian.AppendUint64(buf, uint64(r.ExpiresAt))
	buf = append(buf, byte(len(runtime.Basename)))
	buf = append(buf, runtime.Basename...)
	if !runtime.IsZero() {
		digest, _ := hex.DecodeString(runtime.Digest)
		buf = append(buf, digest...)
	}
	return Prefix + base64.RawURLEncoding.EncodeToString(buf), nil
}

func ParseLocator(raw string, snapshot bool) (Route, manifest.RuntimeIdentity, error) {
	var r Route
	var rt manifest.RuntimeIdentity
	if len(raw) > 800 || !strings.HasPrefix(raw, Prefix) {
		return r, rt, ErrInvalid
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(raw[len(Prefix):])
	if err != nil || len(b) < 28 || len(b) < 28+int(b[0]) {
		return r, rt, ErrInvalid
	}
	n := int(b[0])
	host := string(b[1 : n+1])
	b = b[n+1:]
	r.Address = net.JoinHostPort(host, strconv.Itoa(int(binary.BigEndian.Uint16(b))))
	r.ExportID = uuid.UUID(b[2:18]).String()
	r.ExpiresAt = int64(binary.BigEndian.Uint64(b[18:26]))
	n = int(b[26])
	b = b[27:]
	if snapshot {
		if n == 0 || len(b) != n+32 {
			return r, rt, ErrInvalid
		}
		rt.Basename, rt.Digest = string(b[:n]), hex.EncodeToString(b[n:])
	} else if n != 0 || len(b) != 0 {
		return r, rt, ErrInvalid
	}
	if canonical, err := r.Locator(rt); err != nil || canonical != raw {
		return Route{}, manifest.RuntimeIdentity{}, ErrInvalid
	}
	return r, rt, nil
}
