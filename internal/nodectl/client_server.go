package nodectl

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"

	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

// Admin requests are node-local operations. Every resource client request is
// bound to one immutable CID, including when the caller knows an old token.
func (s *Server) authenticateInstanceRequest(peerPID int, req *Message, token string) error {
	switch req.Type {
	case TypeAdminDrain, TypeAdminStatus, TypeAdminList:
		return nil
	}
	if !resource.ValidClientID(req.ClientID) || req.SandboxID == "" {
		return errors.New("resource: matched client_instances_v1 client required")
	}
	switch req.Type {
	case TypeAdmit, TypeStateSync, resource.TypeRegister:
		return nil // These authenticate the exact immutable lease before mutation.
	}
	r, ok := s.State.ClientSnapshot(req.ClientID)
	if !ok || token == "" || r.Token != token || r.Token != req.Token || r.SandboxID != req.SandboxID || r.PeerPID != peerPID {
		return errors.New("resource: restore the exact CID session")
	}
	return nil
}

func accountReply(a resource.ClientAccount, token string) *Message {
	return &Message{Type: TypeAck, Token: token, Account: &a, ClientFeatures: []string{resource.FeatureClientInstances}}
}

func (i *Inventory) LookupInstanceLease(cid string, peerPID int) (LiveLease, error) {
	if !resource.ValidClientID(cid) {
		return LiveLease{}, errors.New("invalid client ID")
	}
	path := resource.InstanceLeasePath(i.ControllerSocket, cid)
	l, owner, locked, err := resource.InspectLease(path)
	if err != nil {
		return LiveLease{}, err
	}
	if !locked || owner != peerPID || l.Version != resource.InstanceLeaseVersion || l.ClientID != cid || l.PID != peerPID {
		return LiveLease{}, errors.New("instance lease owner mismatch")
	}
	identity, err := resource.IdentifyProcess(peerPID)
	if err != nil || identity != l.Process {
		return LiveLease{}, fmt.Errorf("instance process mismatch: %v", err)
	}
	socket, err := canonicalControllerSocket(l.ControllerSocket)
	if err != nil || socket != i.ControllerSocket || !i.instanceScopeAllowed(l) {
		return LiveLease{}, errors.New("instance controller or scope mismatch")
	}
	l.ControllerSocket = socket
	return LiveLease{Lease: l, Path: path, OwnerPID: owner}, nil
}

func (i *Inventory) instanceScopeAllowed(l resource.Lease) bool {
	if l.Role == resource.RoleHolder {
		if l.CgroupPath != resource.HolderScopePath(l.ClientID) || l.CleanupScope == "" || !i.cgroupAllowed(filepath.Join(l.CleanupScope, "vmm")) {
			return false
		}
		actual, err := resource.ProcessCgroup(l.PID)
		return err == nil && (actual == l.CgroupPath || resource.WithinScope(l.CleanupScope, actual))
	}
	return i.cgroupAllowed(l.CgroupPath) && (l.CleanupScope == "" || filepath.Join(l.CleanupScope, "vmm") == l.CgroupPath)
}

func (s *Server) handleRegisterInstance(conn net.Conn, peerPID int, req *Message, token *string) *Message {
	bad := func(err error) *Message {
		reason := ""
		if errors.Is(err, errHolderRegistrationRetry) {
			reason = "resource_retry"
		}
		return &Message{Type: TypeError, Reason: reason, Msg: err.Error()}
	}
	if s.Inventory == nil {
		return bad(errors.New("instance inventory unavailable"))
	}
	live, err := s.Inventory.LookupInstanceLease(req.ClientID, peerPID)
	if err != nil {
		return bad(err)
	}
	l := live.Lease
	if l.SandboxID != req.SandboxID {
		return bad(errors.New("instance sandbox mismatch"))
	}
	if r, ok := s.State.ClientSnapshot(req.ClientID); ok {
		if r.Process != l.Process || r.LeasePath != live.Path {
			return bad(errors.New("registered identity mismatch"))
		}
		if r.Role == resource.RoleHolder && r.Phase == resource.PhasePending {
			if l.Role != r.Role || l.SourceClientID != r.SourceClientID || req.SourceClientID != l.SourceClientID || l.CgroupPath != r.CgroupPath || l.CleanupScope != r.CleanupScope {
				return bad(errors.New("pending holder lease identity mismatch"))
			}
			registered, err := s.State.RegisterHolder(r.account(), NewToken(), conn)
			if err != nil {
				return bad(err)
			}
			*token = registered.Token
			return accountReply(registered.account(), *token)
		}
		p := s.State.forClient(req.ClientID, req.SandboxID)
		p.mu.Lock()
		current := p.byCID[req.ClientID]
		if current == nil {
			p.mu.Unlock()
			return bad(errors.New("instance ended during registration"))
		}
		delete(p.tokenToCID, current.Token)
		current.Token = NewToken()
		current.Conn = conn
		p.tokenToCID[current.Token] = req.ClientID
		*token = current.Token
		a := current.account()
		p.mu.Unlock()
		return accountReply(a, *token)
	}
	store := clientAccountStore{s.State.accountsOwner().accountDirectory}
	if set, err := store.read(l.SandboxID); err == nil {
		if a, ok := set.Clients[l.ClientID]; ok {
			if a.Process != l.Process || a.LeasePath != live.Path {
				return bad(errors.New("durable identity mismatch"))
			}
			if a.Phase == resource.PhaseReleased {
				return accountReply(a, "")
			}
			if a.Role != resource.RoleHolder || a.Phase != resource.PhasePending || l.Role != a.Role ||
				a.SourceClientID != l.SourceClientID || a.CgroupPath != l.CgroupPath || a.CleanupScope != l.CleanupScope {
				return bad(errors.New("instance inventory has not recovered this account"))
			}
			// Retry the exact pending registration below. The durable account
			// may be visible even though its first directory sync failed.
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return bad(err)
	}
	if l.Role != resource.RoleHolder || req.SourceClientID != l.SourceClientID {
		return bad(errors.New("registration cannot admit a runtime or change source"))
	}
	r, ok := s.State.ClientSnapshot(l.SourceClientID)
	if !ok || r.SandboxID != l.SandboxID || r.Phase != resource.PhaseActive || r.CleanupScope == "" || l.CleanupScope != r.CleanupScope {
		return bad(errors.New("source runtime unavailable"))
	}
	a := resource.ClientAccount{ClientID: l.ClientID, SandboxID: l.SandboxID, Role: resource.RoleHolder, Phase: resource.PhasePending,
		Pool: r.account().Pool, Revision: 1, Process: l.Process, LeasePath: live.Path, CgroupPath: l.CgroupPath, CleanupScope: l.CleanupScope, SourceClientID: l.SourceClientID}
	t := NewToken()
	registered, err := s.State.RegisterHolder(a, t, conn)
	if err != nil {
		return bad(err)
	}
	*token = registered.Token
	return accountReply(registered.account(), *token)
}

func (s *Server) handleSplitInstance(req *Message, token string, peerPID int) *Message {
	r, ok := s.State.ClientSnapshot(req.ClientID)
	if !ok || r.Token != token || r.Process.PID != peerPID {
		return &Message{Type: TypeError, Reason: "session_required", Msg: "authenticated source instance required"}
	}
	if previous, found, err := s.State.SplitReplay(req.ClientID, req.TargetClientID, req.Revision); err != nil {
		return &Message{Type: TypeError, Reason: "resource_retry", Msg: err.Error()}
	} else if found {
		return accountReply(previous, token)
	}
	target, ok := s.State.ClientSnapshot(req.TargetClientID)
	if !ok || s.Inventory == nil {
		return &Message{Type: TypeError, Reason: "holder_pending", Msg: "target holder unavailable"}
	}
	if _, err := s.Inventory.LookupInstanceLease(req.TargetClientID, target.Process.PID); err != nil {
		return &Message{Type: TypeError, Reason: "split_not_committed", Msg: err.Error()}
	}
	h, err := s.State.SplitMemory(token, req.TargetClientID, req.Revision)
	if err != nil {
		reason := "resource_retry"
		if errors.Is(err, errSplitNotCommitted) {
			reason = "split_not_committed"
		}
		return &Message{Type: TypeError, Reason: reason, Msg: err.Error()}
	}
	if s.Admission != nil {
		s.Admission.PushWake()
	}
	return accountReply(h.account(), token)
}

func (s *Server) handleInstanceRelease(req *Message, token string, peerPID int) *Message {
	r, ok := s.State.ClientSnapshot(req.ClientID)
	if !ok || r.Token != token || r.Process.PID != peerPID {
		return &Message{Type: TypeError, Reason: "session_required", Msg: "restore the exact CID session before release"}
	}
	a, err := s.State.EndClient(req.ClientID)
	if err != nil {
		return &Message{Type: TypeError, Reason: "resource_retry", Msg: err.Error()}
	}
	if a.Phase != resource.PhaseReleased {
		return &Message{Type: TypeError, Reason: "source_cleanup_pending", Msg: "source runtime cleanup is pending"}
	}
	if s.Admission != nil {
		s.Admission.PushWake()
	}
	return accountReply(a, token)
}
