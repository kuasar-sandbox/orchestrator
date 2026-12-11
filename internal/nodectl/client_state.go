package nodectl

import (
	"errors"
	"fmt"
	"net"
	"os"

	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

// Unidentified inventory entries retain their synthetic recovery key. Every
// instance-protocol request supplies a validated CID before reaching State.
func clientKey(cid, recovery string) string {
	if cid != "" {
		return cid
	}
	return recovery
}

func (s *State) forClient(cid, sid string) *State {
	if s.pools == nil {
		return s
	}
	if cid != "" {
		for _, p := range s.pools {
			p.mu.Lock()
			found := p.byCID[cid] != nil
			p.mu.Unlock()
			if found {
				return p
			}
		}
	}
	return s.forSID(sid)
}

// runtimeLocked is a business-control selector, never a resource owner key.
// Retiring instances and holders cannot receive a new runtime's control.
func (s *State) runtimeLocked(sid string) *Reservation {
	return s.byCID[s.runtimeBySID[sid]]
}

func (r *Reservation) account() resource.ClientAccount {
	pool := r.ResourcePool
	if pool == "" {
		pool = "default"
	}
	return resource.ClientAccount{ClientID: r.ClientID, SandboxID: r.SandboxID, Role: r.Role, Phase: r.Phase,
		Pool: pool, Memory: r.ReservationMemory, Cache: r.CacheReservation, Revision: r.Revision, Process: r.Process, LeasePath: r.LeasePath, CgroupPath: r.CgroupPath, CleanupScope: r.CleanupScope,
		SourceClientID: r.SourceClientID, SplitSource: r.SplitSource, SplitRevision: r.SplitRevision}
}

func (r *Reservation) applyAccount(a resource.ClientAccount) {
	r.Phase, r.Revision, r.ReservationMemory, r.CacheReservation = a.Phase, a.Revision, a.Memory, a.Cache
	r.CacheMax = max(r.CacheMax, a.Cache)
	r.SourceClientID, r.SplitSource, r.SplitRevision = a.SourceClientID, a.SplitSource, a.SplitRevision
}

// A visible pending registration can be replayed only by its original identity.
// Never acknowledge it until the account replacement and directory sync finish.
var errHolderRegistrationRetry = errors.New("resource: retry pending registration")

// RegisterHolder is invoked after peer/lease authentication. Registration does
// not wait for the parent and carries no authority to debit its reservation.
func (s *State) RegisterHolder(a resource.ClientAccount, token string, conn net.Conn) (Reservation, error) {
	root := s.accountsOwner()
	root.accountsMu.Lock()
	defer root.accountsMu.Unlock()
	p := root.forClient(a.SourceClientID, a.SandboxID)
	if p.pools != nil {
		return Reservation{}, errors.New("resource: source pool unavailable")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	r := p.byCID[a.SourceClientID]
	if r == nil || r.SandboxID != a.SandboxID || r.Role != resource.RoleRuntime {
		return Reservation{}, errors.New("resource: source runtime unavailable")
	}
	if err := a.Validate(); err != nil {
		return Reservation{}, err
	}
	if a.Role != resource.RoleHolder || a.Phase != resource.PhasePending || a.Memory != 0 || a.Cache != 0 || a.Pool != r.account().Pool {
		return Reservation{}, errors.New("resource: registration requires the source pool's zero-balance pending holder")
	}
	h := p.byCID[a.ClientID]
	if h != nil && (h.Process != a.Process || h.LeasePath != a.LeasePath || h.Role != resource.RoleHolder || h.SandboxID != a.SandboxID ||
		h.CgroupPath != a.CgroupPath || h.CleanupScope != a.CleanupScope || h.SourceClientID != a.SourceClientID) {
		return Reservation{}, errors.New("resource: holder identity conflict")
	}
	store := clientAccountStore{root.accountDirectory}
	set, persistErr := store.update(a.SandboxID, func(set *clientAccounts) error {
		if err := set.register(r.account()); err != nil {
			return err
		}
		if old, ok := set.Clients[a.ClientID]; ok && (old.CgroupPath != a.CgroupPath || old.CleanupScope != a.CleanupScope ||
			old.Phase == resource.PhasePending && old.SourceClientID != a.SourceClientID ||
			old.SplitSource != "" && old.SplitSource != a.SourceClientID) {
			return errors.New("resource: durable holder identity conflict")
		}
		return set.register(a)
	})
	if set == nil {
		return Reservation{}, persistErr
	}
	durable := set.Clients[a.ClientID]
	if persistErr != nil && durable.Phase != resource.PhasePending {
		return Reservation{}, persistErr
	}
	if h == nil {
		h = &Reservation{ClientID: a.ClientID, SandboxID: a.SandboxID, Role: resource.RoleHolder, Phase: resource.PhasePending,
			Revision: a.Revision, Process: a.Process, PeerPID: a.Process.PID, LeasePath: a.LeasePath, CgroupPath: a.CgroupPath, CleanupScope: a.CleanupScope, SourceClientID: a.SourceClientID,
			ClientFeatures: []string{resource.FeatureClientInstances}, Capacity: Resources{MemoryBytes: r.Capacity.MemoryBytes}, Stage: resource.PhasePending}
		if durable.Phase != resource.PhaseReleased {
			if err := p.insertLocked(h); err != nil {
				return Reservation{}, errors.Join(persistErr, err)
			}
		}
	}
	// A visible pending account must remain discoverable if the child dies before
	// another Register. Its zero balance leaves the source's charge unchanged.
	// Even with this inventory entry, no Register ACK precedes durable replay.
	if persistErr != nil {
		return Reservation{}, errors.Join(errHolderRegistrationRetry, persistErr)
	}
	if durable.SplitSource != "" {
		// A concurrent Split may have renamed its transaction before losing its ACK.
		// Apply both accounts, rather than adding H's balance on top of the old R.
		if err := p.reconcileSplitLocked(set, a.SourceClientID, a.ClientID); err != nil {
			return Reservation{}, err
		}
	} else if durable.Phase == resource.PhaseReleased {
		if _, err := p.detachLocked(a.ClientID, true); err != nil {
			return Reservation{}, err
		}
	} else {
		h.applyAccount(durable)
	}
	if current := p.byCID[a.ClientID]; current != nil {
		delete(p.tokenToCID, current.Token)
		current.Token, current.Conn = token, conn
		p.tokenToCID[token] = current.ClientID
		return cloneReservation(current), nil
	}
	h.applyAccount(durable)
	h.Token, h.Conn = "", nil
	return cloneReservation(h), nil
}

// This error is returned only before any Split mutation. All storage and
// post-commit reconciliation errors leave the result unknown to the launcher.
var errSplitNotCommitted = errors.New("resource: Split not committed")

func (s *State) SplitMemory(token, holderID string, revision uint64) (Reservation, error) {
	root := s.accountsOwner()
	root.accountsMu.Lock()
	defer root.accountsMu.Unlock()
	p := root.forToken(token)
	p.mu.Lock()
	defer p.mu.Unlock()
	r := p.byTokenLocked(token)
	if r == nil || r.Role != resource.RoleRuntime {
		return Reservation{}, fmt.Errorf("%w: authenticated source session required", errSplitNotCommitted)
	}
	h := p.byCID[holderID]
	if h == nil || h.SandboxID != r.SandboxID {
		return Reservation{}, fmt.Errorf("%w: target holder not registered", errSplitNotCommitted)
	}
	store := clientAccountStore{root.accountDirectory}
	set, err := store.update(r.SandboxID, func(set *clientAccounts) error {
		if existing, ok := set.Clients[holderID]; !ok || existing.SplitSource == "" {
			if r.Provisional || r.Phase != resource.PhaseActive || r.Revision != revision {
				// A conservative Capacity charge is not the confirmed frozen
				// balance, even if its synthetic revision happens to match.
				return fmt.Errorf("%w: source balance/revision is unconfirmed", errSplitNotCommitted)
			}
			// Active runtime budgets need not fsync on every adjustment. Capture
			// fixes the confirmed live balance in the same durable Split commit.
			set.Clients[r.ClientID] = r.account()
		}
		_, err := set.split(r.ClientID, holderID, revision)
		if err != nil {
			return fmt.Errorf("%w: %v", errSplitNotCommitted, err)
		}
		return nil
	})
	if err != nil {
		return Reservation{}, err
	}
	if err = p.reconcileSplitLocked(set, r.ClientID, holderID); err != nil {
		return Reservation{}, err
	}
	if current := p.byCID[holderID]; current != nil {
		return cloneReservation(current), nil
	}
	ended := *h
	ended.applyAccount(set.Clients[holderID])
	return ended, nil
}

// reconcileSplitLocked applies the exact durable outcome without changing
// another generation's dynamic balance, or reviving an ended/released Holder.
func (p *State) reconcileSplitLocked(set *clientAccounts, sourceCID, holderCID string) error {
	for _, id := range []string{sourceCID, holderCID} {
		a, ok := set.Clients[id]
		if !ok {
			return errors.New("resource: incomplete Split result")
		}
		current := p.byCID[id]
		if current == nil {
			if a.Phase == resource.PhaseReleased {
				continue
			}
			return errors.New("resource: Split instance missing from inventory")
		}
		if current.Process != a.Process || current.account().Pool != a.Pool {
			return errors.New("resource: Split inventory identity mismatch")
		}
	}
	for _, id := range []string{sourceCID, holderCID} {
		a := set.Clients[id]
		current := p.byCID[id]
		if current == nil {
			continue
		}
		if a.Phase == resource.PhaseReleased {
			if _, err := p.detachLocked(id, true); err != nil {
				return err
			}
			continue
		}
		next := *current
		next.applyAccount(a)
		if err := p.validateAggregateReplacementLocked([]*Reservation{current}, &next); err != nil {
			return err
		}
		if err := p.removeAggregatesLocked(current); err != nil {
			return err
		}
		current.applyAccount(a)
		if p.runtimeBySID[current.SandboxID] == id && current.Phase != resource.PhaseActive {
			delete(p.runtimeBySID, current.SandboxID)
		}
		if err := p.addAggregatesLocked(current); err != nil {
			return err
		}
	}
	return nil
}

// SplitReplay recognizes the committed transaction before checking target
// liveness. A holder may have ended after the commit whose ACK was lost.
// Authentication of the source session remains the server's prerequisite.
func (s *State) SplitReplay(sourceCID, holderCID string, revision uint64) (resource.ClientAccount, bool, error) {
	root := s.accountsOwner()
	root.accountsMu.Lock()
	defer root.accountsMu.Unlock()
	p := root.forClient(sourceCID, "")
	p.mu.Lock()
	defer p.mu.Unlock()
	source := p.byCID[sourceCID]
	var sid string
	if source != nil {
		sid = source.SandboxID
	}
	if sid == "" {
		return resource.ClientAccount{}, false, errors.New("resource: source session unavailable")
	}
	set, err := (clientAccountStore{root.accountDirectory}).read(sid)
	if errors.Is(err, os.ErrNotExist) {
		return resource.ClientAccount{}, false, nil
	}
	if err != nil {
		return resource.ClientAccount{}, false, err
	}
	h, ok := set.Clients[holderCID]
	if !ok || h.SplitSource == "" {
		return h, false, nil
	}
	// A readable rename is not yet a durable ACK. Repeat the ordinary
	// fsync/rename/directory-sync commit, then reconcile in-memory projections.
	set, err = (clientAccountStore{root.accountDirectory}).update(sid, func(a *clientAccounts) error {
		_, err := a.split(sourceCID, holderCID, revision)
		return err
	})
	if err != nil {
		return resource.ClientAccount{}, true, err
	}
	if err = p.reconcileSplitLocked(set, sourceCID, holderCID); err != nil {
		return resource.ClientAccount{}, true, err
	}
	return set.Clients[holderCID], true, nil
}

// EndClient is called only with completed physical cleanup (or an inventory
// proof for the exact instance). It never treats socket EOF as that proof.
func (s *State) EndClient(cid string) (resource.ClientAccount, error) {
	root := s.accountsOwner()
	root.accountsMu.Lock()
	defer root.accountsMu.Unlock()
	p := root.forClient(cid, "")
	p.mu.Lock()
	defer p.mu.Unlock()
	r := p.byCID[cid]
	if r == nil {
		return resource.ClientAccount{}, errors.New("resource: unknown client")
	}
	store := clientAccountStore{root.accountDirectory}
	set, err := store.update(r.SandboxID, func(set *clientAccounts) error {
		if _, ok := set.Clients[cid]; !ok {
			if err := set.register(r.account()); err != nil {
				return err
			}
		}
		_, err := set.end(cid)
		return err
	})
	if err != nil {
		return resource.ClientAccount{}, err
	}
	for id, a := range set.Clients {
		current := p.byCID[id]
		if current == nil {
			continue
		}
		if id != cid && !(current.SourceClientID == cid && a.SourceClientID == "") {
			continue
		}
		if current.Phase == a.Phase && current.ReservationMemory == a.Memory && current.SourceClientID == a.SourceClientID {
			continue
		}
		if a.Phase == resource.PhaseReleased {
			if _, err := p.detachLocked(id, true); err != nil {
				return resource.ClientAccount{}, err
			}
			continue
		}
		if err := p.removeAggregatesLocked(current); err != nil {
			return resource.ClientAccount{}, err
		}
		current.applyAccount(a)
		if err := p.addAggregatesLocked(current); err != nil {
			return resource.ClientAccount{}, err
		}
	}
	return set.Clients[cid], nil
}

func (s *State) ClientSnapshot(cid string) (Reservation, bool) {
	p := s.forClient(cid, "")
	p.mu.Lock()
	defer p.mu.Unlock()
	r := p.byCID[cid]
	if r == nil {
		return Reservation{}, false
	}
	return cloneReservation(r), true
}

func (s *State) SetAccountDirectory(directory string) error {
	root := s.accountsOwner()
	root.accountsMu.Lock()
	defer root.accountsMu.Unlock()
	if root.accountDirectory != "" && root.accountDirectory != directory {
		return fmt.Errorf("resource: account directory changed")
	}
	root.accountDirectory = directory
	return nil
}

// ClientAccount reads an exact durable instance result. Absence is never an
// acknowledgement of release, even when the process or content has disappeared.
func (s *State) ClientAccount(sid, cid string) (resource.ClientAccount, bool, error) {
	if sid == "" || !resource.ValidClientID(cid) {
		return resource.ClientAccount{}, false, errors.New("resource: invalid account lookup")
	}
	root := s.accountsOwner()
	set, err := (clientAccountStore{root.accountDirectory}).read(sid)
	if errors.Is(err, os.ErrNotExist) {
		return resource.ClientAccount{}, false, nil
	}
	if err != nil {
		return resource.ClientAccount{}, false, err
	}
	a, ok := set.Clients[cid]
	return a, ok, nil
}

// UnsettledClients is a SID selector over independent CID accounts. It is used
// for terminal sandbox cleanup, never to debit or settle any one generation.
func (s *State) UnsettledClients(sid string) (bool, error) {
	root := s.accountsOwner()
	set, err := (clientAccountStore{root.accountDirectory}).read(sid)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return true, err
	}
	if err == nil {
		for _, a := range set.Clients {
			if a.Phase != resource.PhaseReleased {
				return true, nil
			}
		}
	}
	for _, r := range s.SweepSnapshot() {
		if r.SandboxID == sid {
			return true, nil
		}
	}
	return false, nil
}

func (s *State) accountsOwner() *State {
	if s.accountsRoot != nil {
		return s.accountsRoot
	}
	return s
}
func (s *State) hasSandboxClientsLocked(sid string) bool {
	for _, r := range s.byCID {
		if r.SandboxID == sid {
			return true
		}
	}
	return false
}
