package nodectl

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

// recoverClientAccounts restores only durable non-active phases. Active guest
// reservations still use the conservative lease/StateSync recovery path; an
// old, smaller snapshot is never used as their admission charge.
func (i *Inventory) recoverClientAccounts(state *State, controlPIDs map[int]bool) error {
	root := state.accountsOwner()
	if root.accountDirectory == "" {
		return nil
	}
	accounts, err := (clientAccountStore{root.accountDirectory}).list()
	if err != nil {
		return err
	}
	for _, a := range accounts {
		if a.Phase == resource.PhaseReleased {
			continue
		}
		if a.Role == resource.RoleRuntime && a.Phase == resource.PhaseActive {
			l, err := resource.ReadLease(a.LeasePath)
			if err != nil {
				return fmt.Errorf("resource: active CID %s lacks conservative recovery bounds: %w", a.ClientID, err)
			}
			if l.ClientID != a.ClientID || l.Process != a.Process || l.CgroupPath != a.CgroupPath {
				return errors.New("resource: active lease/account identity mismatch")
			}
			if _, err = i.recoverInstanceLease(state, a.LeasePath, l, controlPIDs); err != nil {
				return err
			}
			continue
		}
		p, err := root.accountPool(a)
		if err != nil {
			return err
		}
		r := &Reservation{ClientID: a.ClientID, SandboxID: a.SandboxID, Role: a.Role, Phase: a.Phase, Revision: a.Revision,
			Process: a.Process, PeerPID: a.Process.PID, LeasePath: a.LeasePath, CgroupPath: a.CgroupPath, CleanupScope: a.CleanupScope,
			ReservationMemory: a.Memory, CacheReservation: a.Cache, CacheMax: a.Cache, Capacity: Resources{MemoryBytes: a.Memory}, SourceClientID: a.SourceClientID,
			SplitSource: a.SplitSource, SplitRevision: a.SplitRevision, Stage: a.Phase, RecoverySource: RecoveryLease,
			RecoveryKey: "client:" + a.ClientID, ClientFeatures: []string{resource.FeatureClientInstances}}
		p.mu.Lock()
		err = p.insertLocked(r)
		p.mu.Unlock()
		if err != nil {
			return err
		}
		live, err := a.Process.Alive()
		if err != nil {
			return err
		}
		if live {
			controlPIDs[a.Process.PID] = true
		}
	}
	// All dependencies are installed before any death proof can settle them.
	sort.SliceStable(accounts, func(a, b int) bool {
		return accounts[a].Role == resource.RoleHolder && accounts[b].Role != resource.RoleHolder
	})
	for _, a := range accounts {
		if a.Phase == resource.PhaseReleased || a.Role == resource.RoleRuntime && a.Phase == resource.PhaseActive {
			continue
		}
		r, ok := state.ClientSnapshot(a.ClientID)
		if !ok {
			continue
		}
		if !i.ConsumerLive(r) {
			// A source may still have a pending child killed by this pass.
			// Keep the account and let the ordinary sweep retry its proof.
			if _, err := state.EndClient(a.ClientID); err != nil {
				i.Logf("instance recovery cleanup pending cid=%s: %v", a.ClientID, err)
			}
		}
	}
	return nil
}

// recoverInstanceLease runs even for an unlocked lease: process death may
// leave a VMM or an inherited child in its controlled cleanup scope. Its
// immutable capacity remains the conservative active-runtime recovery bound.
func (i *Inventory) recoverInstanceLease(state *State, path string, l resource.Lease, pids map[int]bool) (bool, error) {
	if l.Version != resource.InstanceLeaseVersion {
		return false, nil
	}
	if l.Validate() != nil || path != resource.InstanceLeasePath(i.ControllerSocket, l.ClientID) {
		return false, errors.New("resource: invalid instance lease inventory")
	}
	if r, ok := state.ClientSnapshot(l.ClientID); ok {
		if r.Process != l.Process || r.SandboxID != l.SandboxID {
			return false, errors.New("resource: instance lease conflicts with account")
		}
		if live, _ := l.Process.Alive(); live {
			pids[l.PID] = true
		}
		return true, nil
	}
	target := state
	root := state.accountsOwner()
	if root.accountDirectory != "" {
		set, err := (clientAccountStore{root.accountDirectory}).read(l.SandboxID)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
		if err == nil {
			if account, ok := set.Clients[l.ClientID]; ok {
				if account.Process != l.Process || account.LeasePath != path || account.CgroupPath != l.CgroupPath || account.CleanupScope != l.CleanupScope {
					return false, errors.New("resource: durable lease identity changed")
				}
				if account.Phase == resource.PhaseReleased {
					if alive, _ := l.Process.Alive(); alive {
						pids[l.PID] = true
					}
					return true, nil
				}
				if account.Role == resource.RoleRuntime && account.Phase == resource.PhaseActive {
					target, err = root.accountPool(account)
					if err != nil {
						return false, err
					}
				} else if account.Role == resource.RoleRuntime && account.Phase != resource.PhaseActive {
					return false, errors.New("resource: fixed account was not recovered before leases")
				}
			}
		}
	}
	if l.Role == resource.RoleHolder {
		return true, nil
	} // zero-balance child remains covered by its runtime scope
	if !i.cgroupAllowed(l.CgroupPath) || l.CleanupScope != "" && filepath.Join(l.CleanupScope, "vmm") != l.CgroupPath {
		return false, errors.New("resource: invalid instance cleanup scope")
	}
	cache, err := resource.CacheMaximumFromFeatures(l.ClientFeatures)
	if err != nil {
		return false, err
	}
	err = target.InstallProvisional(ProvisionalSpec{ClientID: l.ClientID, Process: l.Process, SandboxID: l.SandboxID, PeerPID: l.PID, CgroupPath: l.CgroupPath, CleanupScope: l.CleanupScope,
		Capacity: Resources{MemoryBytes: l.CapacityMemory, CPUMilli: l.CapacityCPUMilli}, ConfiguredAllocatable: Resources{MemoryBytes: l.FloorMemory, CPUMilli: l.FloorCPUMilli},
		ReservationMemory: l.CapacityMemory, CacheReservation: cache, CacheMax: cache, InitialBudget: l.CapacityMemory, RecoverySource: RecoveryLease, RecoveryKey: "client:" + l.ClientID, LeasePath: path, ClientFeatures: l.ClientFeatures})
	if live, _ := l.Process.Alive(); live {
		pids[l.PID] = true
	}
	return true, err
}

func (i *Inventory) instanceLeaseCovered(state *State, l resource.Lease) (bool, error) {
	if l.Version != resource.InstanceLeaseVersion {
		return false, nil
	}
	if r, ok := state.ClientSnapshot(l.ClientID); ok {
		if r.Process != l.Process || r.SandboxID != l.SandboxID {
			return false, fmt.Errorf("resource: recovered instance identity changed")
		}
		return true, nil
	}
	if l.Role == resource.RoleHolder {
		// A child registered before the coordinator could persist it remains
		// covered by its source runtime. Recover its zero-balance pending entry
		// after active leases have been scanned, never as a new VM capacity.
		return true, nil
	}
	if actual, err := resource.IdentifyProcess(l.PID); err != nil || actual != l.Process {
		if os.IsNotExist(err) {
			return true, nil
		}
		return false, fmt.Errorf("resource: lease process identity changed: %v", err)
	}
	return false, nil
}

func (s *State) accountPool(a resource.ClientAccount) (*State, error) {
	if s.pools != nil {
		if p := s.pools[a.Pool]; p != nil {
			return p, nil
		}
	} else {
		name := s.PoolName
		if name == "" {
			name = "default"
		}
		if name == a.Pool {
			return s, nil
		}
	}
	return nil, fmt.Errorf("resource: unsettled CID %s belongs to removed pool %s", a.ClientID, a.Pool)
}
