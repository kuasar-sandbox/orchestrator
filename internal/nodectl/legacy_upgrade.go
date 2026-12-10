package nodectl

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"io"
	"os"
	"path/filepath"
	"strings"
)

const (
	retentionPrepared = "prepared"
	retentionHeld     = "held"
	retentionSettled  = "settled"
	retentionHolding  = "holding"
	retentionAdopting = "adopting"
	retentionActive   = "active"
)

// Read-only legacy schema used solely to reject an upgrade before node drain.
type retainedAccount struct {
	Version    int                 `json:"version"`
	SandboxID  string              `json:"sandbox_id"`
	ID         string              `json:"id"`
	Revision   uint64              `json:"revision"`
	Stage      string              `json:"stage"`
	Captures   []*retainedCapture  `json:"captures"`
	OwnerLease resource.Lease      `json:"owner_lease"`
	OwnerFile  legacyLeaseIdentity `json:"owner_file"`
	OwnerToken string              `json:"owner_token"`
	Handoff    *retainedHandoff    `json:"handoff,omitempty"`
}

type retainedCapture struct {
	Capture         legacyCaptureReference          `json:"capture"`
	Producer        memorycheckpoint.RunIdentity    `json:"producer"`
	CheckpointID    string                          `json:"checkpoint_id"`
	Holder          memorycheckpoint.HolderIdentity `json:"holder"`
	VMM             *memorycheckpoint.VMMIdentity   `json:"vmm,omitempty"`
	Memory          legacyMemoryQuota               `json:"memory"`
	Stage           string                          `json:"stage"`
	Source          legacyReservation               `json:"source"`
	SourceStartTime uint64                          `json:"source_start_time"`
	SourceFile      legacyLeaseIdentity             `json:"source_file"`
}

type retainedHandoff struct {
	ID              string                      `json:"id"`
	AccountRevision uint64                      `json:"account_revision"`
	Candidate       string                      `json:"candidate"`
	File            legacyLeaseIdentity         `json:"file"`
	Lease           resource.Lease              `json:"lease"`
	StartTime       uint64                      `json:"start_time,omitempty"`
	Token           string                      `json:"token"`
	Pool            string                      `json:"pool"`
	InitialBudget   uint64                      `json:"initial_budget"`
	InitialCache    uint64                      `json:"initial_cache"`
	CacheReclaim    *resource.CacheReclaimState `json:"cache_reclaim,omitempty"`
}

func retentionDir(socket string) string { return socket + ".retained" }
func retentionPath(socket, sid string) string {
	return filepath.Join(retentionDir(socket), resource.LeaseFilename(sid))
}

func validateRetainedReceipt(r *retainedAccount) error {
	if r == nil || r.Version != 2 || r.SandboxID == "" || r.ID == "" || r.Revision == 0 {
		return fmt.Errorf("invalid retained account")
	}
	if err := r.OwnerLease.Validate(); err != nil {
		return err
	}
	if r.OwnerLease.SandboxID != r.SandboxID || r.OwnerFile.Inode == 0 {
		return fmt.Errorf("invalid retained owner identity")
	}
	switch r.Stage {
	case retentionHolding, retentionAdopting, retentionActive:
	default:
		return fmt.Errorf("unsupported retained account stage %q", r.Stage)
	}
	if r.Stage == retentionAdopting && r.Handoff == nil {
		return fmt.Errorf("missing retained handoff intent")
	}
	if h := r.Handoff; h != nil {
		if h.ID == "" || h.AccountRevision == 0 || h.AccountRevision > r.Revision || h.Token == "" || h.File.Inode == 0 || h.Pool == "" ||
			h.InitialBudget == 0 || h.InitialBudget > h.Lease.CapacityMemory || h.Lease.SandboxID != r.SandboxID {
			return fmt.Errorf("invalid retained handoff intent")
		}
		if err := h.Lease.Validate(); err != nil {
			return err
		}
	}
	prepared := 0
	keys := make(map[legacyCaptureReference]bool)
	paths := make(map[string]bool)
	ids := make(map[string]bool)
	for _, e := range r.Captures {
		if e == nil || e.Source.SandboxID != r.SandboxID || e.Producer.SandboxID != r.SandboxID || e.CheckpointID == "" ||
			e.Holder.PID != e.Source.PeerPID || e.Holder.StartTime != e.SourceStartTime || e.Holder.SocketPath == "" ||
			e.Memory.MemoryID != e.Capture.MemoryID || e.Memory.Epoch != e.Capture.Epoch || e.Memory.Bytes == 0 ||
			e.Memory.Bytes != e.Source.ReservationMemory || e.Memory.SourcePool == "" || e.SourceStartTime == 0 || e.SourceFile.Inode == 0 {
			return fmt.Errorf("invalid retained capture")
		}
		if err := e.Capture.Validate(); err != nil {
			return err
		}
		if e.VMM != nil && e.VMM.Cgroup.Path != e.Source.CgroupPath {
			return fmt.Errorf("retained VMM cgroup differs from source")
		}
		key := fmt.Sprintf("%s:%d", e.Capture.MemoryID, e.Capture.Epoch)
		if keys[e.Capture] || paths[e.Capture.CapturePath] || ids[key] {
			return fmt.Errorf("duplicate retained capture")
		}
		keys[e.Capture], paths[e.Capture.CapturePath], ids[key] = true, true, true
		switch e.Stage {
		case retentionPrepared:
			prepared++
		case retentionHeld, retentionSettled:
		default:
			return fmt.Errorf("unsupported capture stage %q", e.Stage)
		}
	}
	if prepared > 1 || prepared != 0 && r.Stage != retentionActive {
		return fmt.Errorf("invalid prepared Budget owner")
	}
	return nil
}

// This shape exists only for upgrading the previous single-capture inventory.
// Runtime mutation and new persistence always use a version-2 account.
type legacyRetainedReceipt struct {
	Version         int                             `json:"version"`
	SandboxID       string                          `json:"sandbox_id"`
	Capture         legacyCaptureReference          `json:"capture"`
	Producer        memorycheckpoint.RunIdentity    `json:"producer"`
	CheckpointID    string                          `json:"checkpoint_id"`
	Holder          memorycheckpoint.HolderIdentity `json:"holder"`
	Memory          legacyMemoryQuota               `json:"memory"`
	Stage           string                          `json:"stage"`
	Settled         bool                            `json:"settled,omitempty"`
	Source          legacyReservation               `json:"source"`
	SourceStartTime uint64                          `json:"source_start_time"`
	SourceFile      legacyLeaseIdentity             `json:"source_file"`
	OwnerLease      resource.Lease                  `json:"owner_lease"`
	OwnerFile       legacyLeaseIdentity             `json:"owner_file"`
	OwnerToken      string                          `json:"owner_token"`
	Handoff         *retainedHandoff                `json:"handoff,omitempty"`
}

func strictRetentionJSON(payload []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return fmt.Errorf("trailing retention account data")
	}
	return nil
}

func readRetainedReceipt(path string) (*retainedAccount, error) {
	payload, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var version struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(payload, &version); err != nil {
		return nil, err
	}
	var r retainedAccount
	switch version.Version {
	case 1:
		var legacy legacyRetainedReceipt
		if err := strictRetentionJSON(payload, &legacy); err != nil {
			return nil, err
		}
		stage := retentionHeld
		if legacy.Stage == retentionPrepared {
			stage = retentionPrepared
		}
		if legacy.Settled {
			stage = retentionSettled
		}
		accountStage := legacy.Stage
		if accountStage == retentionPrepared {
			accountStage = retentionActive
			if legacy.Settled {
				accountStage = retentionHolding
			}
		}
		sum := sha256.Sum256([]byte(legacy.SandboxID + "\x00" + legacy.Capture.CapturePath + "\x00" + legacy.Capture.MemoryID))
		r = retainedAccount{Version: 2, SandboxID: legacy.SandboxID, ID: fmt.Sprintf("%x", sum[:]), Revision: 1, Stage: accountStage,
			OwnerLease: legacy.OwnerLease, OwnerFile: legacy.OwnerFile, OwnerToken: legacy.OwnerToken, Handoff: legacy.Handoff,
			Captures: []*retainedCapture{{Capture: legacy.Capture, Producer: legacy.Producer, CheckpointID: legacy.CheckpointID,
				Holder: legacy.Holder, Memory: legacy.Memory, Stage: stage, Source: legacy.Source, SourceStartTime: legacy.SourceStartTime, SourceFile: legacy.SourceFile}}}
		if r.Handoff != nil {
			r.Handoff.AccountRevision = 1
		}
	case 2:
		if err := strictRetentionJSON(payload, &r); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unsupported retained inventory version %d", version.Version)
	}
	if err := validateRetainedReceipt(&r); err != nil {
		return nil, err
	}
	return &r, nil
}

// This is an upgrade barrier, never an importer into the new resource ledger.
func (i *Inventory) requireLegacyDrained() error {
	if err := i.requireNoLiveLegacyLeases(); err != nil {
		return err
	}
	entries, err := os.ReadDir(retentionDir(i.ControllerSocket))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		r, err := readRetainedReceipt(filepath.Join(retentionDir(i.ControllerSocket), e.Name()))
		if err != nil {
			return err
		}
		if r.Handoff != nil {
			return errors.New("resource: legacy handoff must drain before matched upgrade")
		}
		for _, c := range r.Captures {
			if c.Stage != retentionSettled {
				return errors.New("resource: legacy retained memory must drain before matched upgrade")
			}
		}
		_, _, locked, err := resource.InspectLease(r.OwnerLease.Path())
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if locked {
			return errors.New("resource: legacy owner must stop before matched upgrade")
		}
	}
	return nil
}

// These shapes have no runtime or protocol operations.
type legacyCaptureReference struct {
	CapturePath string `json:"capture_path"`
	MemoryID    string `json:"memory_id"`
	OperationID string `json:"operation_id"`
	Epoch       uint64 `json:"epoch"`
}

func (r legacyCaptureReference) Validate() error {
	if r.MemoryID == "" || r.OperationID == "" || r.Epoch == 0 || !filepath.IsAbs(r.CapturePath) || filepath.Clean(r.CapturePath) != r.CapturePath {
		return errors.New("invalid legacy capture reference")
	}
	return nil
}

type legacyMemoryQuota struct {
	MemoryID   string `json:"memory_id"`
	Epoch      uint64 `json:"epoch"`
	SourcePool string `json:"source_pool"`
	Bytes      uint64 `json:"bytes"`
}
type legacyLeaseIdentity struct {
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
}

type legacyReservation struct {
	Reservation
	RetentionPrepared bool `json:"retention_prepared,omitempty"`
}

// Locked v1 leases are still physical responsibilities of the previous binary.
// Reject the matched upgrade before serving any new admission; never import
// them as zero balances or silently take over their SID ownership.
func (i *Inventory) requireNoLiveLegacyLeases() error {
	entries, err := os.ReadDir(resource.LeaseDir(i.ControllerSocket))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		l, _, locked, err := resource.InspectLease(filepath.Join(resource.LeaseDir(i.ControllerSocket), e.Name()))
		if err == nil && locked && l.Version != resource.InstanceLeaseVersion {
			return fmt.Errorf("resource: legacy runtime %s must drain before matched upgrade", l.SandboxID)
		}
	}
	return nil
}
