package nodectl

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"

	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"golang.org/x/sys/unix"
)

const clientAccountsVersion = 1

// clientAccounts is one atomic SID file. The SID only groups the transaction;
// CID is the ownership key, including when entries belong to different pools.
// Content deletion never touches this directory or these release facts.
type clientAccounts struct {
	Version   int                               `json:"version"`
	SandboxID string                            `json:"sandbox_id"`
	Clients   map[string]resource.ClientAccount `json:"clients"`
}

func (a *clientAccounts) validate() error {
	if a.Version != clientAccountsVersion || a.SandboxID == "" || a.Clients == nil {
		return errors.New("resource: invalid account file")
	}
	for cid, c := range a.Clients {
		if cid != c.ClientID || c.SandboxID != a.SandboxID {
			return errors.New("resource: account ownership mismatch")
		}
		if err := c.Validate(); err != nil {
			return err
		}
		if c.SourceClientID != "" {
			r, ok := a.Clients[c.SourceClientID]
			if !ok || r.Role != resource.RoleRuntime || r.Phase == resource.PhaseReleased || r.Pool != c.Pool {
				return errors.New("resource: missing or inconsistent source responsibility")
			}
		}
	}
	return nil
}

func (a *clientAccounts) register(c resource.ClientAccount) error {
	if err := c.Validate(); err != nil {
		return err
	}
	if c.SandboxID != a.SandboxID {
		return errors.New("resource: sandbox mismatch")
	}
	if old, ok := a.Clients[c.ClientID]; ok {
		if old.Process != c.Process || old.Role != c.Role || old.Pool != c.Pool || old.LeasePath != c.LeasePath {
			return errors.New("resource: client identity reused")
		}
		// Register never overwrites a balance or revives an ended instance.
		return nil
	}
	if c.Role == resource.RoleHolder {
		r, ok := a.Clients[c.SourceClientID]
		if c.Phase != resource.PhasePending || c.Memory != 0 || c.SplitSource != "" || !ok || r.Role != resource.RoleRuntime || r.Phase != resource.PhaseActive || c.Pool != r.Pool {
			return errors.New("resource: invalid pending holder")
		}
	}
	a.Clients[c.ClientID] = c
	return nil
}

// split is called only after authenticating the source session and verifying
// both exact process/lease identities. The holder ID is the sole replay key.
func (a *clientAccounts) split(source, target string, revision uint64) (resource.ClientAccount, error) {
	h, ok := a.Clients[target]
	if !ok || h.Role != resource.RoleHolder {
		return h, errors.New("resource: holder not registered")
	}
	if h.SplitSource != "" {
		if h.SplitSource != source || h.SplitRevision != revision {
			return h, errors.New("resource: split replay conflict")
		}
		return h, nil
	}
	r, ok := a.Clients[source]
	if !ok || r.Role != resource.RoleRuntime || r.Phase != resource.PhaseActive || r.Revision != revision || r.Memory == 0 ||
		h.Phase != resource.PhasePending || h.SourceClientID != source || h.Pool != r.Pool {
		return h, errors.New("resource: stale or conflicting split")
	}
	h.Memory, h.Phase, h.SplitSource, h.SplitRevision = r.Memory, resource.PhaseActive, source, revision
	h.Revision++
	r.Memory, r.Phase = 0, resource.PhaseRetiring
	r.Revision++
	a.Clients[source], a.Clients[target] = r, h
	return h, nil
}

// end records physical cleanup of this client. Holder death is deliberately
// insufficient to release Q while its source runtime remains responsible.
// Runtime cleanup and dependent-holder settlement share the same commit.
func (a *clientAccounts) end(cid string) (resource.ClientAccount, error) {
	c, ok := a.Clients[cid]
	if !ok {
		return c, errors.New("resource: unknown client; release is unproven")
	}
	if c.Phase == resource.PhaseReleased || c.Phase == resource.PhaseEnded {
		return c, nil
	}
	if c.Role == resource.RoleRuntime {
		for _, h := range a.Clients {
			if h.SourceClientID == cid && h.Phase == resource.PhasePending {
				return c, errors.New("resource: pending holder cleanup is unproven")
			}
		}
	}
	c.Phase = resource.PhaseEnded
	c.Revision++
	if c.Role == resource.RoleRuntime {
		for id, h := range a.Clients {
			if h.SourceClientID != cid {
				continue
			}
			// Before Split, inherited FDs are covered by R. Its cleanup proof
			// must include these pending children; do not infer their death.
			h.SourceClientID = ""
			h.Revision++
			if h.Phase == resource.PhaseEnded {
				h.Memory, h.Phase = 0, resource.PhaseReleased
			}
			a.Clients[id] = h
		}
	}
	if c.Role == resource.RoleRuntime || c.SourceClientID == "" || c.SplitSource == "" {
		c.Memory, c.Cache, c.Phase, c.SourceClientID = 0, 0, resource.PhaseReleased, ""
	}
	a.Clients[cid] = c
	return c, nil
}

// clientAccountStore uses the same write/fsync/rename/directory-sync contract as
// the existing node receipt store. A failed acknowledgement is ambiguous:
// callers re-read/replay the CID transaction instead of restoring old balances.
// After rename, update returns the visible set even on a directory-sync error.
// This permits conservative inventory tracking, never a success acknowledgment.
type clientAccountStore struct{ directory string }

func (s clientAccountStore) path(sid string) string {
	return filepath.Join(s.directory, fmt.Sprintf("%x.json", sha256.Sum256([]byte(sid))))
}

func (s clientAccountStore) update(sid string, change func(*clientAccounts) error) (*clientAccounts, error) {
	if sid == "" || !filepath.IsAbs(s.directory) {
		return nil, errors.New("resource: invalid account location")
	}
	if err := os.MkdirAll(s.directory, 0700); err != nil {
		return nil, err
	}
	path := s.path(sid)
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	defer lock.Close()
	if err = unix.Flock(int(lock.Fd()), unix.LOCK_EX); err != nil {
		return nil, err
	}
	a, err := s.read(sid)
	if errors.Is(err, os.ErrNotExist) {
		a, err = &clientAccounts{Version: clientAccountsVersion, SandboxID: sid, Clients: map[string]resource.ClientAccount{}}, nil
	}
	if err != nil {
		return nil, err
	}
	if err = change(a); err != nil {
		return nil, err
	}
	if err = a.validate(); err != nil {
		return nil, err
	}
	data, err := json.Marshal(a)
	if err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(s.directory, ".accounts-")
	if err != nil {
		return nil, err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return nil, err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return nil, err
	}
	d, err := os.Open(s.directory)
	if err != nil {
		return a, err
	}
	if err = errors.Join(d.Sync(), d.Close()); err != nil {
		return a, err
	}
	return a, nil
}

func (s clientAccountStore) read(sid string) (*clientAccounts, error) {
	f, err := os.OpenFile(s.path(sid), os.O_RDONLY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	var a clientAccounts
	if err = dec.Decode(&a); err != nil {
		return nil, err
	}
	var extra any
	if err = dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("resource: trailing account data")
	}
	if a.SandboxID != sid {
		return nil, errors.New("resource: account file identity mismatch")
	}
	return &a, a.validate()
}

func (s clientAccountStore) list() ([]resource.ClientAccount, error) {
	entries, err := os.ReadDir(s.directory)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []resource.ClientAccount
	for _, e := range entries {
		if filepath.Ext(e.Name()) != ".json" {
			continue
		}
		if !e.Type().IsRegular() {
			return nil, errors.New("resource: invalid account file type")
		}
		// Read the SID only to select the normal strict, identity-checked read.
		b, err := os.ReadFile(filepath.Join(s.directory, e.Name()))
		if err != nil {
			return nil, err
		}
		var header struct {
			SandboxID string `json:"sandbox_id"`
		}
		if err = json.Unmarshal(b, &header); err != nil {
			return nil, err
		}
		if filepath.Base(s.path(header.SandboxID)) != e.Name() {
			return nil, errors.New("resource: account filename mismatch")
		}
		a, err := s.read(header.SandboxID)
		if err != nil {
			return nil, err
		}
		for _, c := range a.Clients {
			out = append(out, c)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ClientID < out[j].ClientID })
	return out, nil
}
