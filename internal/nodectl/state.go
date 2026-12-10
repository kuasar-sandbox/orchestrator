package nodectl

import (
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"net"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

const (
	StageAdmitted  = "admitted"
	StageCreating  = "creating"
	StageStartup   = "startup"
	StageRestoring = "restoring"
	StageSettled   = "settled"
	StageReleased  = "released"
)

const (
	RecoveryAdmit          = "admit"
	RecoveryLease          = "lease"
	RecoveryManagedPIDFile = "managed-pidfile"
	RecoveryCgroup         = "cgroup"
	RecoveryUnknownLease   = "unknown-lease"
	RecoveryUnknownManaged = "unknown-managed"
	RecoverySynced         = "synced"
)

type Resources struct {
	MemoryBytes uint64 `json:"memory_bytes"`
	CPUMilli    uint64 `json:"cpu_milli"`
}

// cpuMilliCeil keeps resource accounting on the conservative side and maps
// every positive CPU floor to a non-zero protocol value. sandboxer's cgroup
// policy likewise maps sub-millicore allocations to the minimum CPU weight.
func cpuMilliCeil(cpu float64) uint64 {
	if cpu <= 0 {
		return 0
	}
	return uint64(math.Ceil(cpu * 1000))
}

// scaleUint64Floor applies a validated configuration factor without first
// converting the byte count to float64. That conversion loses integer
// precision above 2^53 and can make admission thresholds inconsistent with
// the checked uint64 reservation aggregate. Factors outside [0, 1] are
// conservatively clamped; ResolveConfig rejects them before normal use.
func scaleUint64Floor(value uint64, factor float64) uint64 {
	if value == 0 || factor <= 0 || math.IsNaN(factor) {
		return 0
	}
	if factor >= 1 {
		return value
	}
	ratio := new(big.Rat).SetFloat64(factor)
	if ratio == nil {
		return 0
	}
	scaled := new(big.Int).Mul(new(big.Int).SetUint64(value), ratio.Num())
	scaled.Quo(scaled, ratio.Denom())
	return scaled.Uint64()
}

func (r Resources) Sub(other Resources) Resources {
	out := r
	if other.MemoryBytes > out.MemoryBytes {
		out.MemoryBytes = 0
	} else {
		out.MemoryBytes -= other.MemoryBytes
	}
	if other.CPUMilli > out.CPUMilli {
		out.CPUMilli = 0
	} else {
		out.CPUMilli -= other.CPUMilli
	}
	return out
}

// Reservation is controller-owned mutable state. State methods return copies;
// no caller receives a pointer stored in the maps.
type Reservation struct {
	ClientID       string                   `json:"client_id"`
	Role           string                   `json:"role,omitempty"`
	Phase          string                   `json:"phase,omitempty"`
	Revision       uint64                   `json:"revision,omitempty"`
	Process        resource.ProcessIdentity `json:"process"`
	SourceClientID string                   `json:"source_client_id,omitempty"`
	SplitSource    string                   `json:"split_source,omitempty"`
	SplitRevision  uint64                   `json:"split_revision,omitempty"`

	ResourcePool string `json:"resource_pool,omitempty"`
	Token        string `json:"token"`
	SandboxID    string `json:"sandbox_id"`
	PeerPID      int    `json:"sandbox_ctl_pid,omitempty"`
	CgroupPath   string `json:"cgroup_path,omitempty"`
	CleanupScope string
	Capacity     Resources `json:"capacity"`
	// ConfiguredAllocatable.MemoryBytes is settled guest headroom;
	// ConfiguredAllocatable.CPUMilli retains the CPU guarantee/weight meaning.
	// ReservationMemory is node charge, not guest demand or a balloon/cgroup
	// target. InitialBudget is counted by the pre-settled concurrency pool and
	// becomes zero at Settled without changing ReservationMemory.
	ConfiguredAllocatable Resources `json:"configured_allocatable"`
	ReservationMemory     uint64    `json:"reservation_memory"`
	// CacheReservation is host cache memory (not Guest Budget/Capacity).
	CacheReservation uint64 `json:"cache_reservation,omitempty"`
	CacheCoordinated bool   `json:"cache_coordinated,omitempty"`
	// CacheRecoveryUnknown means no trustworthy cache allocation upper bound is available.
	CacheRecoveryUnknown  bool   `json:"cache_recovery_unknown,omitempty"`
	CacheMax              uint64 `json:"cache_max,omitempty"`
	CacheReclaimTarget    uint64 `json:"cache_reclaim_target,omitempty"`
	CacheReclaimSeq       uint64 `json:"cache_reclaim_seq,omitempty"`
	cacheReclaimUpdatedAt time.Time
	InitialBudget         uint64 `json:"initial_budget,omitempty"`

	Stage                 string    `json:"stage"`
	StageEnteredAt        time.Time `json:"stage_entered_at"`
	LastHeartbeatAt       time.Time `json:"last_heartbeat_at"`
	OOMCount              uint64    `json:"oom_count"`
	LastHostMemoryCurrent uint64    `json:"last_host_memory_current,omitempty"`
	LastReportAt          time.Time `json:"last_report_at,omitempty"`

	Provisional    bool     `json:"provisional,omitempty"`
	RecoverySource string   `json:"recovery_source,omitempty"`
	RecoveryKey    string   `json:"recovery_key,omitempty"`
	LeasePath      string   `json:"lease_path,omitempty"`
	StartupExpired bool     `json:"startup_expired,omitempty"`
	ClientFeatures []string `json:"client_features,omitempty"`
	Conn           net.Conn `json:"-"`
}

func (r Reservation) identity() string {
	if r.Token != "" {
		return "token:" + r.Token
	}
	return "recovery:" + r.RecoveryKey
}

type Watermarks struct {
	OperationalMarginFactor float64 `json:"operational_margin_factor"`
	HighFactor              float64 `json:"high_factor"`
	LowFactor               float64 `json:"low_factor"`
	EmergencyFactor         float64 `json:"emergency_factor"`
	StartupFactor           float64 `json:"startup_factor"`
}

type Zone string

const (
	ZoneGreen    Zone = "green"
	ZoneYellow   Zone = "yellow"
	ZoneRed      Zone = "red"
	ZoneCritical Zone = "critical"
)

// State is a rebuildable in-memory view. All aggregate fields are updated in
// the same critical section as their reservation transition.
type cacheDemandAge struct {
	since    time.Time
	last     time.Time
	amount   uint64
	identity string
}

type State struct {
	accountDirectory string
	runtimeBySID     map[string]string

	mu sync.Mutex
	// Configuration publishes State before durable inventory is recovered.
	// Only the server that owns the controller socket may publish readiness.
	inventoryReady atomic.Bool
	// The root gate covers routed insertions and checkpoint ownership changes.
	// Holding it across route + mutation prevents a stale Sync from recreating
	// the same SID in its previous pool after a cross-pool handoff.
	accountsMu   sync.Mutex
	accountsRoot *State
	// A multi-pool State routes the existing controller's operations to ledgers.
	// Ledgers have no server, admission worker or lifecycle owner of their own.
	pools         map[string]*State
	bindings      map[string]string
	PoolName      string
	CapacityLimit Resources
	CPUWatermarks Watermarks
	placements    map[string]Placement
	poolAllocator *Allocator
	ResolvePool   func(sid string, pid int, cgroup string) (string, error)

	byCID       map[string]*Reservation
	tokenToCID  map[string]string
	cgroupToCID map[string]string

	reservedMemory            uint64
	reservedCache             uint64
	cacheDemandSince          map[string]cacheDemandAge
	CachePoolCapacity         uint64
	CacheLowWatermark         *uint64
	admissionCacheDemand      map[string]cacheDemandAge
	cacheRecoveryUnknownCount int
	allocatedCPU              uint64
	startupInFlight           uint64
	provisionalCount          int
	unknownCount              int
	pressure                  pressureState
	pressureWake              chan struct{}

	NodeBudget        Resources
	HostReserved      Resources
	OperationalMargin Resources
	AllocatablePool   Resources
	Wm                Watermarks
}

// InventoryReady reports whether the controller has recovered its durable
// inventory and initialized its listener. An empty State before that boundary
// cannot prove the absence of a retained memory obligation. Pool ledgers share
// the readiness of their controller root.
func (s *State) InventoryReady() bool {
	return s != nil && s.accountsOwner().inventoryReady.Load()
}

func NewState(physicalMem uint64, physicalCPUMilli uint64,
	hostReservedMem uint64, hostReservedCPUMilli uint64, wm Watermarks) *State {
	node := Resources{MemoryBytes: physicalMem, CPUMilli: physicalCPUMilli}
	host := Resources{MemoryBytes: hostReservedMem, CPUMilli: hostReservedCPUMilli}
	budget := node.Sub(host)
	margin := Resources{
		MemoryBytes: scaleUint64Floor(budget.MemoryBytes, wm.OperationalMarginFactor),
		CPUMilli:    scaleUint64Floor(budget.CPUMilli, wm.OperationalMarginFactor),
	}
	return &State{
		NodeBudget: node, HostReserved: host, OperationalMargin: margin,
		AllocatablePool: budget.Sub(margin), Wm: wm,
		byCID: make(map[string]*Reservation), tokenToCID: make(map[string]string),
		cgroupToCID: make(map[string]string), cacheDemandSince: make(map[string]cacheDemandAge), admissionCacheDemand: make(map[string]cacheDemandAge),
	}
}

func IsPreSettled(stage string) bool {
	switch stage {
	case StageAdmitted, StageCreating, StageStartup, StageRestoring:
		return true
	default:
		return false
	}
}

func (s *State) startupPoolBytesLocked() uint64 {
	return scaleUint64Floor(s.AllocatablePool.MemoryBytes, s.Wm.StartupFactor)
}

func (s *State) memoryZoneLocked() Zone {
	s.initPressureLocked()
	s.advancePressureLocked(s.pressure.clock())
	return s.pressure.record.Zone
}

func (s *State) memoryZoneForReservedLocked(reserved uint64) Zone {
	if s.AllocatablePool.MemoryBytes == 0 {
		return ZoneCritical // runtime memory must always have a finite budget
	}
	zone := zoneForUsage(reserved, s.AllocatablePool.MemoryBytes, s.Wm)
	if s.CPUWatermarks.HighFactor > 0 {
		zone = maxZone(zone, zoneForRatio(s.allocatedCPU, s.AllocatablePool.CPUMilli, s.CPUWatermarks))
	}
	return zone
}

func zoneForRatio(used, limit uint64, wm Watermarks) Zone {
	if limit == 0 {
		return ZoneGreen
	}
	use := ratio(used, limit)
	switch {
	case use >= 1-wm.EmergencyFactor:
		return ZoneCritical
	case use >= wm.HighFactor:
		return ZoneRed
	case use >= wm.LowFactor:
		return ZoneYellow
	default:
		return ZoneGreen
	}
}

func zoneForUsage(reserved, pool uint64, wm Watermarks) Zone {
	if pool == 0 {
		return ZoneGreen // omitted dimensions are unlimited
	}
	high := scaleUint64Floor(pool, wm.HighFactor)
	low := scaleUint64Floor(pool, wm.LowFactor)
	emerg := scaleUint64Floor(pool, wm.EmergencyFactor)
	criticalStart := uint64(0)
	if emerg < pool {
		criticalStart = pool - emerg
	}
	switch {
	case reserved >= criticalStart:
		return ZoneCritical
	case reserved >= high:
		return ZoneRed
	case reserved >= low:
		return ZoneYellow
	default:
		return ZoneGreen
	}
}

type AdmissionSnapshot struct {
	Pool            Resources
	Reserved        Resources
	StartupPool     uint64
	StartupInFlight uint64
	EmergencyMemory uint64
	Zone            Zone
}

func (s *State) AdmissionSnapshot() AdmissionSnapshot {
	if s.pools != nil {
		var out AdmissionSnapshot
		for _, p := range s.pools {
			v := p.AdmissionSnapshot()
			out.Pool = addResourcesSaturating(out.Pool, v.Pool)
			out.Reserved = addResourcesSaturating(out.Reserved, v.Reserved)
			out.StartupPool = addResourcesSaturating(Resources{MemoryBytes: out.StartupPool}, Resources{MemoryBytes: v.StartupPool}).MemoryBytes
			out.StartupInFlight = addResourcesSaturating(Resources{MemoryBytes: out.StartupInFlight}, Resources{MemoryBytes: v.StartupInFlight}).MemoryBytes
			out.EmergencyMemory = addResourcesSaturating(Resources{MemoryBytes: out.EmergencyMemory}, Resources{MemoryBytes: v.EmergencyMemory}).MemoryBytes
			out.Zone = nodeZone(out.Zone, v.Zone)
		}
		return out
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return AdmissionSnapshot{
		Pool:        s.AllocatablePool,
		Reserved:    Resources{MemoryBytes: s.reservedMemory, CPUMilli: s.allocatedCPU},
		StartupPool: s.startupPoolBytesLocked(), StartupInFlight: s.startupInFlight,
		EmergencyMemory: scaleUint64Floor(s.AllocatablePool.MemoryBytes, s.Wm.EmergencyFactor),
		Zone:            s.memoryZoneLocked(),
	}
}

type ResourceSnapshot struct {
	NodeBudget                Resources
	HostReserved              Resources
	OperationalMargin         Resources
	AllocatablePool           Resources
	Reserved                  Resources
	CacheAllocated            uint64 `json:"cache_allocated"`
	CacheRecoveryUnknownCount int    `json:"cache_recovery_unknown_count"`
	StartupInFlight           uint64
	ReservationCount          int
	ProvisionalCount          int
	UnknownCount              int
	Zone                      Zone
	RawZone                   Zone
}

func (s *State) ResourceSnapshot() ResourceSnapshot {
	if s.pools != nil {
		return s.aggregateResourceSnapshot()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.resourceSnapshotLocked()
}

func (s *State) resourceSnapshotLocked() ResourceSnapshot {
	return ResourceSnapshot{
		NodeBudget: s.NodeBudget, HostReserved: s.HostReserved,
		OperationalMargin: s.OperationalMargin, AllocatablePool: s.AllocatablePool,
		Reserved:                  Resources{MemoryBytes: s.reservedMemory, CPUMilli: s.allocatedCPU},
		CacheAllocated:            s.reservedCache,
		CacheRecoveryUnknownCount: s.cacheRecoveryUnknownCount,
		StartupInFlight:           s.startupInFlight, ReservationCount: len(s.byCID),
		ProvisionalCount: s.provisionalCount, UnknownCount: s.unknownCount,
		Zone: s.memoryZoneLocked(), RawZone: s.memoryZoneForReservedLocked(s.reservedMemory),
	}
}

func (s *State) addAggregatesLocked(r *Reservation) error {
	charge, err := reservationMemoryCharge(r)
	if err != nil {
		return err
	}
	mem, err := checkedAggregateAdd(s.reservedMemory, charge, "memory reservation")
	if err != nil {
		return err
	}
	cpu, err := checkedAggregateAdd(s.allocatedCPU, runtimeCPU(r), "CPU allocation")
	if err != nil {
		return err
	}
	startup, err := checkedAggregateAdd(s.startupInFlight, aggregateStartupCharge(r), "initial Budget")
	if err != nil {
		return err
	}
	cacheTotal, err := checkedAggregateAdd(s.reservedCache, r.CacheReservation, "cache reservation")
	if err != nil {
		return err
	}
	s.reservedMemory, s.allocatedCPU, s.startupInFlight, s.reservedCache = mem, cpu, startup, cacheTotal
	if r.CacheRecoveryUnknown {
		s.cacheRecoveryUnknownCount++
	}
	if r.Provisional {
		s.provisionalCount++
	}
	if r.RecoverySource == RecoveryUnknownLease || r.RecoverySource == RecoveryUnknownManaged {
		s.unknownCount++
	}
	s.initPressureLocked()
	if ob, found := s.pressure.obligations[r.SandboxID]; found && ob.accountCharge && !ob.cleanup {
		ob.cleanup = true
		s.pressure.cleanup++
		s.pressure.obligations[r.SandboxID] = ob
	}
	s.memoryZoneLocked()
	s.pressure.lastReservationChange = s.pressure.clock()
	s.signalPressureLocked()
	return nil
}

// CPU is constant across startup/settled. Zero on the legacy wire means the
// sandbox omitted allocatable.cpu, so use its declared capacity.
func runtimeCPU(r *Reservation) uint64 {
	if r.Role == resource.RoleHolder || r.Phase == resource.PhaseRetiring || r.Phase == resource.PhaseEnded {
		return 0
	}

	if r.ConfiguredAllocatable.CPUMilli != 0 {
		return r.ConfiguredAllocatable.CPUMilli
	}
	return r.Capacity.CPUMilli
}

func reservationMemoryCharge(r *Reservation) (uint64, error) {
	if r == nil {
		return 0, nil
	}
	return r.ReservationMemory, nil
}

func aggregateStartupCharge(r *Reservation) uint64 {
	if r != nil && r.Role != resource.RoleHolder && r.Phase != resource.PhaseRetiring && r.Phase != resource.PhaseEnded && IsPreSettled(r.Stage) {
		return r.InitialBudget
	}
	return 0
}

func checkedAggregateAdd(current, delta uint64, name string) (uint64, error) {
	next, carry := bits.Add64(current, delta, 0)
	if carry != 0 {
		return 0, fmt.Errorf("%s aggregate overflow", name)
	}
	return next, nil
}

func checkedAggregateSub(current, delta uint64, name string) (uint64, error) {
	if delta > current {
		return 0, fmt.Errorf("%s aggregate underflow", name)
	}
	return current - delta, nil
}

// validateAggregateReplacementLocked proves that removing the listed current
// reservations and inserting add cannot overflow any conservative aggregate.
// It runs before indexes/maps are changed so a failed Admit or StateSync keeps
// the previous charge intact.
func (s *State) validateAggregateReplacementLocked(remove []*Reservation, add *Reservation) error {
	mem, cpu, startup, cache := s.reservedMemory, s.allocatedCPU, s.startupInFlight, s.reservedCache
	provisional, unknown, cacheUnknown := s.provisionalCount, s.unknownCount, s.cacheRecoveryUnknownCount
	seen := make(map[*Reservation]struct{}, len(remove))
	for _, r := range remove {
		if r == nil {
			continue
		}
		if _, ok := seen[r]; ok {
			continue
		}
		seen[r] = struct{}{}
		var err error
		charge, chargeErr := reservationMemoryCharge(r)
		if chargeErr != nil {
			return chargeErr
		}
		if mem, err = checkedAggregateSub(mem, charge, "memory reservation"); err != nil {
			return err
		}
		if cache, err = checkedAggregateSub(cache, r.CacheReservation, "cache reservation"); err != nil {
			return err
		}
		if cpu, err = checkedAggregateSub(cpu, runtimeCPU(r), "CPU allocation"); err != nil {
			return err
		}
		if startup, err = checkedAggregateSub(startup, aggregateStartupCharge(r), "initial Budget"); err != nil {
			return err
		}
		if r.CacheRecoveryUnknown {
			if cacheUnknown <= 0 {
				return fmt.Errorf("unknown cache recovery aggregate underflow")
			}
			cacheUnknown--
		}
		if r.Provisional {
			if provisional <= 0 {
				return fmt.Errorf("provisional reservation aggregate underflow")
			}
			provisional--
		}
		if r.RecoverySource == RecoveryUnknownLease || r.RecoverySource == RecoveryUnknownManaged {
			if unknown <= 0 {
				return fmt.Errorf("unknown reservation aggregate underflow")
			}
			unknown--
		}
	}
	var err error
	if add != nil {
		charge, chargeErr := reservationMemoryCharge(add)
		if chargeErr != nil {
			return chargeErr
		}
		if mem, err = checkedAggregateAdd(mem, charge, "memory reservation"); err != nil {
			return err
		}
		if _, err = checkedAggregateAdd(cache, add.CacheReservation, "cache reservation"); err != nil {
			return err
		}
		if cpu, err = checkedAggregateAdd(cpu, runtimeCPU(add), "CPU allocation"); err != nil {
			return err
		}
		_, err = checkedAggregateAdd(startup, aggregateStartupCharge(add), "initial Budget")
	}
	return err
}

func (s *State) replaceReservationMemoryLocked(r *Reservation, memory uint64) error {
	if r.ReservationMemory == memory {
		return nil
	}
	next := cloneReservation(r)
	next.ReservationMemory = memory
	if err := s.validateAggregateReplacementLocked([]*Reservation{r}, &next); err != nil {
		return err
	}
	if err := s.removeAggregatesLocked(r); err != nil {
		return err
	}
	old := r.ReservationMemory
	r.ReservationMemory = memory
	r.Revision++
	if err := s.addAggregatesLocked(r); err != nil {
		r.ReservationMemory = old
		r.Revision--
		_ = s.addAggregatesLocked(r)
		return err
	}
	return nil
}

func (s *State) removeAggregatesLocked(r *Reservation) error {
	charge, err := reservationMemoryCharge(r)
	if err != nil {
		return err
	}
	mem, err := checkedAggregateSub(s.reservedMemory, charge, "memory reservation")
	if err != nil {
		return err
	}
	cpu, err := checkedAggregateSub(s.allocatedCPU, runtimeCPU(r), "CPU allocation")
	if err != nil {
		return err
	}
	startup, err := checkedAggregateSub(s.startupInFlight, aggregateStartupCharge(r), "initial Budget")
	if err != nil {
		return err
	}
	if r.CacheRecoveryUnknown && s.cacheRecoveryUnknownCount <= 0 {
		return fmt.Errorf("unknown cache recovery aggregate underflow")
	}
	if r.Provisional && s.provisionalCount <= 0 {
		return fmt.Errorf("provisional reservation aggregate underflow")
	}
	unknown := r.RecoverySource == RecoveryUnknownLease || r.RecoverySource == RecoveryUnknownManaged
	if unknown && s.unknownCount <= 0 {
		return fmt.Errorf("unknown reservation aggregate underflow")
	}
	cacheTotal, err := checkedAggregateSub(s.reservedCache, r.CacheReservation, "cache reservation")
	if err != nil {
		return err
	}
	s.reservedMemory, s.allocatedCPU, s.startupInFlight, s.reservedCache = mem, cpu, startup, cacheTotal
	if r.CacheRecoveryUnknown {
		s.cacheRecoveryUnknownCount--
	}
	if r.Provisional {
		s.provisionalCount--
	}
	if unknown {
		s.unknownCount--
	}
	s.initPressureLocked()
	s.pressure.lastReservationChange = s.pressure.clock()
	return nil
}

func cloneReservation(r *Reservation) Reservation {
	out := *r
	out.ClientFeatures = append([]string(nil), r.ClientFeatures...)
	return out
}

func (s *State) deleteLocked(sid string) (*Reservation, error) {
	return s.detachLocked(sid, true)
}

// Replacement removes an index entry without claiming physical release.
func (s *State) detachLocked(cid string, released bool) (*Reservation, error) {
	r := s.byCID[cid]
	if r == nil {
		return nil, nil
	}
	if err := s.removeAggregatesLocked(r); err != nil {
		return nil, err
	}
	delete(s.byCID, cid)
	activeRuntime := s.runtimeBySID[r.SandboxID] == r.ClientID
	if activeRuntime {
		delete(s.runtimeBySID, r.SandboxID)
	}
	s.initPressureLocked()
	if ob, ok := s.pressure.obligations[r.SandboxID]; released && ok && ob.cleanup && !ob.cleanupOwner && !s.hasSandboxClientsLocked(r.SandboxID) {
		ob.cleanup = false
		if ob.retired {
			delete(s.pressure.obligations, r.SandboxID)
		} else {
			s.pressure.obligations[r.SandboxID] = ob
		}
		s.pressure.cleanup--
	}
	// Grow demands are keyed by SandboxID, but belong to one Runtime token.
	// A late retiring generation must not erase its successor's demand.
	key := "grow:" + r.SandboxID
	if d := s.pressure.demands[key]; r.Role == resource.RoleRuntime && d != nil && d.identity == r.Token {
		s.clearDemandLocked(key)
	}
	if r.Token != "" {
		delete(s.cacheDemandSince, r.Token)
	}
	if released && activeRuntime && s.pressure.exclusive == r.SandboxID {
		s.pressure.exclusive = ""
	}
	s.signalPressureLocked()
	if r.Token != "" && s.tokenToCID[r.Token] == cid {
		delete(s.tokenToCID, r.Token)
		if s.poolAllocator != nil {
			s.poolAllocator.CleanupHistory(r.Token)
		}
	}
	if r.CgroupPath != "" && s.cgroupToCID[r.CgroupPath] == cid {
		delete(s.cgroupToCID, r.CgroupPath)
	}
	return r, nil
}

func (s *State) insertLocked(r *Reservation) error {
	r.ClientID = clientKey(r.ClientID, r.SandboxID)
	if s.runtimeBySID == nil {
		s.runtimeBySID = map[string]string{}
	}
	if r.Role == "" {
		r.Role = resource.RoleRuntime
	}
	if r.Phase == "" {
		r.Phase = resource.PhaseActive
	}
	if r.Revision == 0 {
		r.Revision = 1
	}

	r.ResourcePool = s.PoolName
	if err := validateReservation(r); err != nil {
		return err
	}
	if _, exists := s.byCID[r.ClientID]; exists {
		return fmt.Errorf("sandbox %q already has a reservation", r.SandboxID)
	}
	if r.Role == resource.RoleRuntime && r.Phase == resource.PhaseActive && s.runtimeLocked(r.SandboxID) != nil {
		return fmt.Errorf("sandbox %q already has an active runtime", r.SandboxID)
	}
	if r.Token != "" {
		if _, exists := s.tokenToCID[r.Token]; exists {
			return fmt.Errorf("token already exists")
		}
	}
	if r.CgroupPath != "" {
		if sid, exists := s.cgroupToCID[r.CgroupPath]; exists && sid != r.ClientID {
			return fmt.Errorf("cgroup %q already belongs to %q", r.CgroupPath, sid)
		}
	}
	if err := s.validateAggregateReplacementLocked(nil, r); err != nil {
		return err
	}
	if r.Token != "" {
		s.tokenToCID[r.Token] = r.ClientID
	}
	if r.CgroupPath != "" {
		s.cgroupToCID[r.CgroupPath] = r.ClientID
	}
	s.byCID[r.ClientID] = r
	if r.Role == resource.RoleRuntime && r.Phase == resource.PhaseActive {
		s.runtimeBySID[r.SandboxID] = r.ClientID
	}
	if err := s.addAggregatesLocked(r); err != nil {
		delete(s.byCID, r.ClientID)
		if s.runtimeBySID[r.SandboxID] == r.ClientID {
			delete(s.runtimeBySID, r.SandboxID)
		}
		if r.Token != "" && s.tokenToCID[r.Token] == r.ClientID {
			delete(s.tokenToCID, r.Token)
		}
		if r.CgroupPath != "" && s.cgroupToCID[r.CgroupPath] == r.ClientID {
			delete(s.cgroupToCID, r.CgroupPath)
		}
		return err
	}
	return nil
}

func validateReservation(r *Reservation) error {
	if r == nil || r.SandboxID == "" {
		return fmt.Errorf("reservation sandbox id is required")
	}
	if r.CacheReservation > r.CacheMax ||
		r.ReservationMemory > r.Capacity.MemoryBytes || r.ConfiguredAllocatable.MemoryBytes > r.Capacity.MemoryBytes ||
		r.ConfiguredAllocatable.CPUMilli > r.Capacity.CPUMilli || r.InitialBudget > r.Capacity.MemoryBytes {
		return fmt.Errorf("reservation resources exceed capacity")
	}
	return nil
}

type ProvisionalSpec struct {
	ClientID string
	Process  resource.ProcessIdentity

	SandboxID             string
	PeerPID               int
	CgroupPath            string
	CleanupScope          string
	Capacity              Resources
	ConfiguredAllocatable Resources
	ReservationMemory     uint64
	CacheReservation      uint64
	CacheMax              uint64
	CacheRecoveryUnknown  bool
	InitialBudget         uint64
	RecoverySource        string
	RecoveryKey           string
	LeasePath             string
	ClientFeatures        []string
	Now                   time.Time
}

func (s *State) InstallProvisional(spec ProvisionalSpec) error {
	root := s.accountsOwner()
	root.accountsMu.Lock()
	defer root.accountsMu.Unlock()
	return s.installProvisional(spec)
}

func (s *State) installProvisional(spec ProvisionalSpec) error {
	if s.pools != nil && s.forClient(spec.ClientID, spec.SandboxID) == s && s.ResolvePool != nil {
		name, err := s.ResolvePool(spec.SandboxID, spec.PeerPID, spec.CgroupPath)
		if err != nil {
			return err
		}
		if err := s.BindResourcePool(spec.SandboxID, name); err != nil {
			return err
		}

	}
	if p := s.forClient(spec.ClientID, spec.SandboxID); p != s {
		return p.installProvisional(spec)
	}
	if s.pools != nil {
		return fmt.Errorf("cannot recover resource pool for %s", spec.SandboxID)
	}
	if spec.RecoverySource == RecoveryUnknownLease || spec.RecoverySource == RecoveryUnknownManaged {
		spec.Capacity = s.AllocatablePool
		// Charge unknown declarations against the entire finite scheduling
		// envelope, which can exceed the runtime memory pool.
		spec.Capacity.MemoryBytes = max(spec.Capacity.MemoryBytes, s.CapacityLimit.MemoryBytes)
		spec.Capacity.CPUMilli = max(spec.Capacity.CPUMilli, s.CapacityLimit.CPUMilli)
		spec.ConfiguredAllocatable = Resources{CPUMilli: s.AllocatablePool.CPUMilli}
		spec.ReservationMemory = s.AllocatablePool.MemoryBytes
		spec.InitialBudget = s.AllocatablePool.MemoryBytes
	}
	if spec.CacheMax == 0 && (spec.RecoverySource == RecoveryUnknownLease || spec.RecoverySource == RecoveryUnknownManaged || spec.RecoverySource == RecoveryCgroup) {
		spec.CacheRecoveryUnknown = true
	}
	if spec.SandboxID == "" || spec.RecoveryKey == "" || spec.ReservationMemory == 0 {
		return fmt.Errorf("invalid provisional reservation")
	}
	if spec.Now.IsZero() {
		spec.Now = time.Now()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing := s.byCID[clientKey(spec.ClientID, spec.SandboxID)]; existing != nil {
		if existing.Provisional && existing.RecoveryKey == spec.RecoveryKey {
			return nil
		}
		return fmt.Errorf("sandbox %q already reserved", spec.SandboxID)
	}
	if spec.CgroupPath != "" {
		if sid, exists := s.cgroupToCID[spec.CgroupPath]; exists {
			return fmt.Errorf("cgroup %q already belongs to %q", spec.CgroupPath, sid)
		}
	}
	r := &Reservation{
		ClientID: clientKey(spec.ClientID, spec.SandboxID), Process: spec.Process,
		SandboxID: spec.SandboxID, PeerPID: spec.PeerPID, CgroupPath: spec.CgroupPath, CleanupScope: spec.CleanupScope,
		Capacity: spec.Capacity, ConfiguredAllocatable: spec.ConfiguredAllocatable,
		CacheRecoveryUnknown: spec.CacheRecoveryUnknown,
		ReservationMemory:    spec.ReservationMemory, CacheReservation: spec.CacheReservation, CacheMax: spec.CacheMax, InitialBudget: spec.InitialBudget, Stage: StageStartup,
		StageEnteredAt: spec.Now, LastHeartbeatAt: spec.Now,
		Provisional: true, RecoverySource: spec.RecoverySource,
		RecoveryKey: spec.RecoveryKey, LeasePath: spec.LeasePath,
		ClientFeatures: append([]string(nil), spec.ClientFeatures...),
	}
	return s.insertLocked(r)
}

func (s *State) HasCgroup(path string) bool {
	if s.pools != nil {
		for _, p := range s.pools {
			if p.HasCgroup(path) {
				return true
			}
		}
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.cgroupToCID[path]
	return ok
}

type AdmitSpec struct {
	ClientID string
	Process  resource.ProcessIdentity

	Admission             *LaunchAdmission // authenticated in-process launch; nil for inventory/tests
	CacheCoordinated      bool
	SandboxID             string
	PeerPID               int
	CgroupPath            string
	CleanupScope          string
	Capacity              Resources
	ConfiguredAllocatable Resources
	InitialBudget         uint64
	CacheMax              uint64
	InitialCache          uint64
	Token                 string
	LeasePath             string
	ClientFeatures        []string
	Conn                  net.Conn
	Now                   time.Time
}

// A recovered legacy cache has a conservative charge but no cache fields on
// its Admit wire. That absence cannot return the already-held cache to the pool.
func cacheAdmitMatches(r *Reservation, spec AdmitSpec, exact bool) bool {
	if !resource.HasFeature(spec.ClientFeatures, resource.FeatureCacheBudgetV1) {
		return !resource.HasFeature(r.ClientFeatures, resource.FeatureCacheBudgetV1) && spec.CacheMax == 0 && spec.InitialCache == 0
	}
	return r.CacheMax == spec.CacheMax && (!exact || r.CacheReservation == spec.InitialCache)
}

func provisionalFeaturesMatch(r *Reservation, features []string) bool {
	return slices.Equal(r.ClientFeatures, features) ||
		r.Provisional && r.RecoverySource == RecoveryManagedPIDFile && len(r.ClientFeatures) == 0
}

// CanReplayAdmit reports whether an Admit is replacing an already-accounted
// recovery upper bound or replaying an ACK-lost, not-yet-advanced session. It
// never authorizes a new consumer: identity and immutable resource contract
// must match exactly, and Admit performs the same checks again atomically.
func (s *State) CanReplayAdmit(spec AdmitSpec) bool {
	if p := s.forClient(spec.ClientID, spec.SandboxID); p != s {
		return p.CanReplayAdmit(spec)
	}
	if spec.SandboxID == "" || spec.PeerPID <= 0 || spec.InitialBudget == 0 ||
		spec.InitialBudget > spec.Capacity.MemoryBytes {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.byCID[clientKey(spec.ClientID, spec.SandboxID)]
	if r == nil || r.PeerPID != spec.PeerPID || r.CgroupPath != spec.CgroupPath ||
		r.Capacity != spec.Capacity || r.ConfiguredAllocatable != spec.ConfiguredAllocatable || !cacheAdmitMatches(r, spec, false) ||
		!provisionalFeaturesMatch(r, spec.ClientFeatures) {
		return false
	}
	if r.Provisional {
		return spec.InitialBudget <= r.ReservationMemory &&
			spec.InitialCache <= r.CacheReservation
	}
	return r.Stage == StageAdmitted && r.ReservationMemory == spec.InitialBudget &&
		cacheAdmitMatches(r, spec, true) && r.InitialBudget == spec.InitialBudget
}

// Admit atomically replaces a matching provisional reservation or creates a
// new precise reservation. A retry by the same lease owner is idempotent and
// receives a fresh session token without double charging.
func (s *State) Admit(spec AdmitSpec) (Reservation, net.Conn, error) {
	root := s.accountsOwner()
	root.accountsMu.Lock()
	defer root.accountsMu.Unlock()
	return s.admit(spec)
}

func (s *State) admit(spec AdmitSpec) (Reservation, net.Conn, error) {
	if p := s.forClient(spec.ClientID, spec.SandboxID); p != s {
		return p.admit(spec)
	}
	if s.pools != nil {
		return Reservation{}, nil, fmt.Errorf("resource pool identity unavailable")
	}
	if (spec.CacheMax > 0 || spec.InitialCache > 0) && !resource.HasFeature(spec.ClientFeatures, resource.FeatureCacheBudgetV1) {
		return Reservation{}, nil, fmt.Errorf("cache admission requires negotiated cache budget")
	}
	if spec.SandboxID == "" || spec.Token == "" || spec.InitialBudget == 0 {
		return Reservation{}, nil, fmt.Errorf("invalid admit reservation")
	}
	if spec.Now.IsZero() {
		spec.Now = time.Now()
	}
	r := &Reservation{
		ClientID: clientKey(spec.ClientID, spec.SandboxID), Role: resource.RoleRuntime, Phase: resource.PhaseActive, Revision: 1, Process: spec.Process,
		Token: spec.Token, SandboxID: spec.SandboxID, PeerPID: spec.PeerPID,
		CgroupPath: spec.CgroupPath, CleanupScope: spec.CleanupScope, Capacity: spec.Capacity, ConfiguredAllocatable: spec.ConfiguredAllocatable,
		ReservationMemory: spec.InitialBudget,
		CacheReservation:  spec.InitialCache,
		CacheCoordinated:  spec.CacheCoordinated,
		CacheMax:          spec.CacheMax,
		InitialBudget:     spec.InitialBudget,
		Stage:             StageAdmitted, StageEnteredAt: spec.Now, LastHeartbeatAt: spec.Now,
		RecoverySource: RecoveryAdmit, LeasePath: spec.LeasePath,
		ClientFeatures: append([]string(nil), spec.ClientFeatures...), Conn: spec.Conn,
	}
	if err := validateReservation(r); err != nil {
		return Reservation{}, nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	wasExclusive := s.pressure.exclusive == spec.SandboxID
	if claim, ok := s.placements[spec.SandboxID]; ok {
		if claim.Capacity != spec.Capacity {
			return Reservation{}, nil, fmt.Errorf("resource capacity differs from reserved placement")
		}
	} else if s.byCID[clientKey(spec.ClientID, spec.SandboxID)] == nil && !fits(s.scheduledLocked(), spec.Capacity, s.CapacityLimit) {
		return Reservation{}, nil, fmt.Errorf("resource pool scheduling capacity exhausted")
	}
	var oldConn net.Conn
	if s.byCID[clientKey(spec.ClientID, spec.SandboxID)] == nil && spec.InitialCache > 0 && s.cacheRecoveryUnknownCount > 0 {
		return Reservation{}, nil, &AdmissionWaitError{Outcome: Outcome{Status: OutcomeShortTermBlock, Block: BlockedByCacheRecovery}}
	}
	if s.byCID[clientKey(spec.ClientID, spec.SandboxID)] == nil && spec.Admission != nil {
		oc := s.admissionWithCacheLocked(spec.SandboxID, spec.InitialBudget, spec.InitialCache, *spec.Admission)
		if oc.Status != OutcomeAdmitted {
			return Reservation{}, nil, &AdmissionWaitError{Outcome: oc}
		}
	}
	if existing := s.byCID[clientKey(spec.ClientID, spec.SandboxID)]; existing != nil {
		if existing.Provisional {
			if spec.InitialCache > existing.CacheReservation {
				return Reservation{}, nil, fmt.Errorf("sandbox %q initial cache reservation exceeds recovered charge", spec.SandboxID)
			}
			if spec.InitialBudget > existing.ReservationMemory {
				return Reservation{}, nil, fmt.Errorf("sandbox %q initial reservation %d exceeds recovered charge %d", spec.SandboxID, spec.InitialBudget, existing.ReservationMemory)
			}
			if existing.PeerPID > 0 && spec.PeerPID > 0 && existing.PeerPID != spec.PeerPID {
				return Reservation{}, nil, fmt.Errorf("sandbox %q provisional owner mismatch", spec.SandboxID)
			}
			if existing.CgroupPath != "" && existing.CgroupPath != spec.CgroupPath {
				return Reservation{}, nil, fmt.Errorf("sandbox %q provisional cgroup mismatch", spec.SandboxID)
			}
			if existing.Capacity != (Resources{}) && existing.Capacity != spec.Capacity {
				return Reservation{}, nil, fmt.Errorf("sandbox %q provisional capacity mismatch", spec.SandboxID)
			}
			if existing.ConfiguredAllocatable != (Resources{}) && existing.ConfiguredAllocatable != spec.ConfiguredAllocatable {
				return Reservation{}, nil, fmt.Errorf("sandbox %q provisional headroom mismatch", spec.SandboxID)
			}
			if !provisionalFeaturesMatch(existing, spec.ClientFeatures) || !cacheAdmitMatches(existing, spec, false) {
				return Reservation{}, nil, fmt.Errorf("sandbox %q provisional client features mismatch", spec.SandboxID)
			}
		} else if existing.Stage != StageAdmitted || existing.PeerPID == 0 ||
			existing.PeerPID != spec.PeerPID || existing.CgroupPath != spec.CgroupPath ||
			existing.Capacity != spec.Capacity || existing.ConfiguredAllocatable != spec.ConfiguredAllocatable ||
			existing.ReservationMemory != spec.InitialBudget ||
			existing.InitialBudget != spec.InitialBudget ||
			!cacheAdmitMatches(existing, spec, true) ||
			!slices.Equal(existing.ClientFeatures, spec.ClientFeatures) {
			return Reservation{}, nil, fmt.Errorf("sandbox %q already admitted with a different session contract", spec.SandboxID)
		}
		if !resource.HasFeature(spec.ClientFeatures, resource.FeatureCacheBudgetV1) {
			r.CacheReservation, r.CacheMax = existing.CacheReservation, existing.CacheMax
			r.CacheRecoveryUnknown = existing.CacheRecoveryUnknown
		}
		oldConn = existing.Conn
	}
	if sid := s.tokenToCID[spec.Token]; sid != "" && sid != clientKey(spec.ClientID, spec.SandboxID) {
		return Reservation{}, nil, fmt.Errorf("token already belongs to sandbox %q", sid)
	}
	otherSID := s.cgroupToCID[spec.CgroupPath]
	if otherSID != "" && otherSID != clientKey(spec.ClientID, spec.SandboxID) {
		other := s.byCID[otherSID]
		if other == nil || !other.Provisional || other.RecoverySource != RecoveryCgroup {
			return Reservation{}, nil, fmt.Errorf("cgroup %q already belongs to live sandbox %q", spec.CgroupPath, otherSID)
		}
	}
	var replacements []*Reservation
	if existing := s.byCID[clientKey(spec.ClientID, spec.SandboxID)]; existing != nil {
		replacements = append(replacements, existing)
	}
	if otherSID != "" && otherSID != clientKey(spec.ClientID, spec.SandboxID) {
		replacements = append(replacements, s.byCID[otherSID])
	}
	if err := s.validateAggregateReplacementLocked(replacements, r); err != nil {
		return Reservation{}, oldConn, err
	}
	if s.byCID[clientKey(spec.ClientID, spec.SandboxID)] != nil {
		if _, err := s.detachLocked(clientKey(spec.ClientID, spec.SandboxID), false); err != nil {
			return Reservation{}, oldConn, err
		}
	}
	if otherSID != "" && otherSID != clientKey(spec.ClientID, spec.SandboxID) {
		if _, err := s.detachLocked(otherSID, false); err != nil {
			return Reservation{}, oldConn, err
		}
	}
	if err := s.insertLocked(r); err != nil {
		return Reservation{}, oldConn, err
	}
	if wasExclusive || (spec.Admission != nil && spec.Admission.SavedSource) {
		s.pressure.exclusive = spec.SandboxID
	}
	s.clearDemandLocked("admit:" + spec.SandboxID)
	delete(s.admissionCacheDemand, "admit:"+spec.SandboxID)
	return cloneReservation(r), oldConn, nil
}

type SyncSpec struct {
	ClientID string
	Process  resource.ProcessIdentity

	CacheCoordinated      bool
	SandboxID             string
	PeerPID               int
	CgroupPath            string
	CleanupScope          string
	Capacity              Resources
	ConfiguredAllocatable Resources
	ReservationMemory     uint64
	CacheReservation      uint64
	CacheMax              uint64
	Settled               bool
	HostMemoryCurrent     uint64
	Token                 string
	LeasePath             string
	ClientFeatures        []string
	Conn                  net.Conn
	Now                   time.Time
}

func (s *State) Sync(spec SyncSpec) (Reservation, []net.Conn, error) {
	root := s.accountsOwner()
	root.accountsMu.Lock()
	defer root.accountsMu.Unlock()
	return s.syncReservation(spec)
}

func (s *State) syncReservation(spec SyncSpec) (Reservation, []net.Conn, error) {
	if s.pools != nil && s.forClient(spec.ClientID, spec.SandboxID) == s {
		if s.ResolvePool == nil {
			return Reservation{}, nil, fmt.Errorf("resource pool identity unavailable")
		}
		name, err := s.ResolvePool(spec.SandboxID, spec.PeerPID, spec.CgroupPath)
		if err != nil {
			return Reservation{}, nil, err
		}
		if err := s.BindResourcePool(spec.SandboxID, name); err != nil {
			return Reservation{}, nil, err
		}
	}
	if p := s.forClient(spec.ClientID, spec.SandboxID); p != s {
		return p.syncReservation(spec)
	}
	if spec.SandboxID == "" || spec.Token == "" || spec.ReservationMemory == 0 || spec.ReservationMemory > spec.Capacity.MemoryBytes ||
		spec.CacheReservation > spec.CacheMax ||
		((spec.CacheReservation > 0 || spec.CacheMax > 0) && !resource.HasFeature(spec.ClientFeatures, resource.FeatureCacheBudgetV1)) {
		return Reservation{}, nil, fmt.Errorf("invalid state sync")
	}
	if spec.Now.IsZero() {
		spec.Now = time.Now()
	}
	stage := StageStartup
	initialBudget := spec.ReservationMemory
	if spec.Settled {
		stage = StageSettled
		initialBudget = 0
	}
	r := &Reservation{
		ClientID: clientKey(spec.ClientID, spec.SandboxID), Role: resource.RoleRuntime, Phase: resource.PhaseActive, Revision: 1, Process: spec.Process,
		Token: spec.Token, SandboxID: spec.SandboxID, PeerPID: spec.PeerPID,
		CgroupPath: spec.CgroupPath, CleanupScope: spec.CleanupScope, Capacity: spec.Capacity, ConfiguredAllocatable: spec.ConfiguredAllocatable,
		ReservationMemory: spec.ReservationMemory, CacheReservation: spec.CacheReservation, CacheMax: spec.CacheMax, CacheCoordinated: spec.CacheCoordinated, InitialBudget: initialBudget,
		Stage: stage, StageEnteredAt: spec.Now, LastHeartbeatAt: spec.Now,
		RecoverySource: RecoverySynced, LeasePath: spec.LeasePath,
		ClientFeatures: append([]string(nil), spec.ClientFeatures...), Conn: spec.Conn,
	}
	if spec.HostMemoryCurrent > 0 {
		r.LastHostMemoryCurrent = spec.HostMemoryCurrent
		r.LastReportAt = spec.Now
	}
	if err := validateReservation(r); err != nil {
		return Reservation{}, nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	wasExclusive := s.pressure.exclusive == spec.SandboxID
	var oldConns []net.Conn
	if claim, ok := s.placements[spec.SandboxID]; ok && claim.Capacity != spec.Capacity {
		return Reservation{}, nil, fmt.Errorf("state sync capacity differs from reserved placement")
	}
	existing := s.byCID[clientKey(spec.ClientID, spec.SandboxID)]
	if existing != nil {
		if existing.Role == resource.RoleHolder || existing.Phase != resource.PhaseActive {
			return Reservation{}, nil, fmt.Errorf("passive instance cannot StateSync an active budget")
		}
		r.Revision = existing.Revision
		if r.ReservationMemory != existing.ReservationMemory {
			r.Revision++
		}
		if existing.PeerPID > 0 && spec.PeerPID > 0 && existing.PeerPID != spec.PeerPID {
			return Reservation{}, nil, fmt.Errorf("sandbox %q owner mismatch", spec.SandboxID)
		}
		if existing.Conn != nil && existing.Conn != spec.Conn {
			oldConns = append(oldConns, existing.Conn)
		}
	}
	if sid := s.tokenToCID[spec.Token]; sid != "" && sid != clientKey(spec.ClientID, spec.SandboxID) {
		return Reservation{}, nil, fmt.Errorf("token already belongs to sandbox %q", sid)
	}
	otherSID := s.cgroupToCID[spec.CgroupPath]
	// A repaired/now-readable live lease can replace the synthetic unknown
	// entry only through the same authenticated lease pathname and lock owner.
	// A PID match alone is not identity and cannot clear another barrier.
	var unknownLease *Reservation
	if spec.PeerPID > 0 && spec.LeasePath != "" {
		for _, candidate := range s.byCID {
			if candidate.Provisional && candidate.RecoverySource == RecoveryUnknownLease &&
				candidate.LeasePath == spec.LeasePath && candidate.PeerPID == spec.PeerPID {
				unknownLease = candidate
				break
			}
		}
	}
	if existing == nil && otherSID == "" && unknownLease == nil {
		return Reservation{}, nil, fmt.Errorf("state sync has no recovered reservation")
	}
	if otherSID != "" && otherSID != clientKey(spec.ClientID, spec.SandboxID) {
		other := s.byCID[otherSID]
		if other == nil || !other.Provisional || other.RecoverySource != RecoveryCgroup {
			return Reservation{}, nil, fmt.Errorf("cgroup %q already belongs to live sandbox %q", spec.CgroupPath, otherSID)
		}
		if other.Conn != nil && other.Conn != spec.Conn {
			oldConns = append(oldConns, other.Conn)
		}
	}
	var replacements []*Reservation
	if existing != nil {
		replacements = append(replacements, existing)
	}
	if otherSID != "" && otherSID != clientKey(spec.ClientID, spec.SandboxID) {
		replacements = append(replacements, s.byCID[otherSID])
	}
	if unknownLease != nil {
		replacements = append(replacements, unknownLease)
	}
	// StateSync reconciles an already charged live/recovered consumer. Normal
	// paths replace Capacity-provisional or response-ambiguous state with an
	// equal or smaller sandbox baseline; allowing it to manufacture a larger
	// charge would bypass admission and could reuse pool headroom already
	// granted elsewhere.
	replacedMemory, replacedCache := uint64(0), uint64(0)
	recoveredCacheMax := uint64(0)
	cacheUnknown, cacheBoundKnown := false, false
	seenReplacement := make(map[*Reservation]struct{}, len(replacements))
	for _, replaced := range replacements {
		if replaced == nil {
			continue
		}
		if _, seen := seenReplacement[replaced]; seen {
			continue
		}
		seenReplacement[replaced] = struct{}{}
		cacheUnknown = cacheUnknown || replaced.CacheRecoveryUnknown
		cacheBoundKnown = cacheBoundKnown || (!replaced.CacheRecoveryUnknown && (replaced.CacheMax > 0 || resource.HasFeature(replaced.ClientFeatures, resource.FeatureCacheBudgetV1)))
		recoveredCacheMax = max(recoveredCacheMax, replaced.CacheMax)
		var addErr error
		charge, chargeErr := reservationMemoryCharge(replaced)
		if chargeErr != nil {
			return Reservation{}, oldConns, chargeErr
		}
		replacedCache, addErr = checkedAggregateAdd(replacedCache, replaced.CacheReservation, "state sync cache replacement")
		if addErr != nil {
			return Reservation{}, oldConns, addErr
		}
		replacedMemory, addErr = checkedAggregateAdd(replacedMemory, charge, "state sync replacement")
		if addErr != nil {
			return Reservation{}, oldConns, addErr
		}
	}
	syncTotal, err := reservationMemoryCharge(r)
	if err != nil {
		return Reservation{}, oldConns, err
	}
	if syncTotal > replacedMemory {
		return Reservation{}, oldConns, fmt.Errorf("state sync Guest reservation %d exceeds recovered charge %d", syncTotal, replacedMemory)
	}
	cacheReport := resource.HasFeature(spec.ClientFeatures, resource.FeatureCacheBudgetV1)
	if !cacheReport {
		// Legacy StateSync has no cache baseline. Preserve a trustworthy
		// recovery upper bound, or retain the independent unknown barrier.
		r.CacheReservation = replacedCache
		r.CacheMax = max(recoveredCacheMax, replacedCache)
		r.CacheRecoveryUnknown = cacheUnknown
	}
	if r.CacheReservation > replacedCache && !(cacheUnknown && !cacheBoundKnown && cacheReport && spec.PeerPID > 0) {
		return Reservation{}, oldConns, fmt.Errorf("state sync cache reservation %d exceeds recovered charge %d", r.CacheReservation, replacedCache)
	}
	if err := validateReservation(r); err != nil {
		return Reservation{}, oldConns, err
	}
	if err := s.validateAggregateReplacementLocked(replacements, r); err != nil {
		return Reservation{}, oldConns, err
	}
	for replaced := range seenReplacement {
		if _, err := s.detachLocked(replaced.ClientID, false); err != nil {
			return Reservation{}, oldConns, err
		}
	}
	if err := s.insertLocked(r); err != nil {
		return Reservation{}, oldConns, err
	}
	if wasExclusive {
		if spec.Settled {
			s.pressure.exclusive = ""
		} else {
			s.pressure.exclusive = spec.SandboxID
		}
	}
	return cloneReservation(r), oldConns, nil
}

func (s *State) byTokenLocked(token string) *Reservation {
	return s.byCID[s.tokenToCID[token]]
}

func (s *State) SetSettled(token string, hostMemoryCurrent uint64, now time.Time) (Reservation, bool, error) {
	if p := s.forToken(token); p != s {
		return p.SetSettled(token, hostMemoryCurrent, now)
	}
	if now.IsZero() {
		now = time.Now()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.byTokenLocked(token)
	if r == nil {
		return Reservation{}, false, nil
	}
	next := cloneReservation(r)
	next.Stage, next.InitialBudget = StageSettled, 0
	if err := s.validateAggregateReplacementLocked([]*Reservation{r}, &next); err != nil {
		return Reservation{}, true, err
	}
	if err := s.removeAggregatesLocked(r); err != nil {
		return Reservation{}, true, err
	}
	oldStage, oldStageEnteredAt, oldHeartbeatAt := r.Stage, r.StageEnteredAt, r.LastHeartbeatAt
	oldInitialBudget := r.InitialBudget
	oldHostMemoryCurrent, oldReportAt := r.LastHostMemoryCurrent, r.LastReportAt
	r.Stage, r.StageEnteredAt, r.LastHeartbeatAt = StageSettled, now, now
	r.InitialBudget = 0
	if hostMemoryCurrent > 0 {
		r.LastHostMemoryCurrent, r.LastReportAt = hostMemoryCurrent, now
	}
	if err := s.addAggregatesLocked(r); err != nil {
		r.Stage, r.StageEnteredAt, r.LastHeartbeatAt = oldStage, oldStageEnteredAt, oldHeartbeatAt
		r.InitialBudget = oldInitialBudget
		r.LastHostMemoryCurrent, r.LastReportAt = oldHostMemoryCurrent, oldReportAt
		_ = s.addAggregatesLocked(r)
		return Reservation{}, true, err
	}
	if s.pressure.exclusive == r.SandboxID {
		s.pressure.exclusive = ""
	}
	s.signalPressureLocked()
	return cloneReservation(r), true, nil
}

type GrantResult struct {
	Reservation Reservation
	Decision    GrantDecision
	Zone        Zone
}

// ReconcileAndGrant applies one existing RequestBudget transaction atomically.
// current is the sandbox's absolute safe reservation baseline. It may reduce
// the controller's value after a locally completed shrink, but may never
// exceed it. requested==0 is therefore a pure shrink commit. Any grow grant is
// computed only after that reconciliation and the response always describes
// current+GrantedDelta.
func (s *State) ReconcileAndGrant(token string, current, requested uint64, urgency string, allocator *Allocator) (GrantResult, bool, error) {
	if p := s.forToken(token); p != s {
		return p.ReconcileAndGrant(token, current, requested, urgency, allocator)
	}
	if s.poolAllocator != nil {
		allocator = s.poolAllocator
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.byTokenLocked(token)
	if r == nil || r.Provisional {
		return GrantResult{}, false, nil
	}
	if r.Role == resource.RoleHolder || r.Phase != resource.PhaseActive {
		return GrantResult{Reservation: cloneReservation(r)}, true, fmt.Errorf("checkpoint memory capture freezes the current Budget")
	}
	if current == 0 || current > r.Capacity.MemoryBytes {
		return GrantResult{}, true, fmt.Errorf("current reservation %d outside (0, %d]", current, r.Capacity.MemoryBytes)
	}
	if current > r.ReservationMemory {
		return GrantResult{}, true, fmt.Errorf("current reservation %d exceeds controller reservation %d", current, r.ReservationMemory)
	}
	oldReservation := r.ReservationMemory
	reusable := oldReservation - current
	reused := requested
	if reused > reusable {
		reused = reusable
	}
	baseReservation, carry := bits.Add64(current, reused, 0)
	if carry != 0 || baseReservation > r.Capacity.MemoryBytes {
		return GrantResult{}, true, fmt.Errorf("reconciled reservation overflows capacity")
	}
	oldTotal, err := reservationMemoryCharge(r)
	if err != nil {
		return GrantResult{}, true, err
	}
	reservedWithoutCurrent, err := checkedAggregateSub(s.reservedMemory, oldTotal, "memory reservation")
	if err != nil {
		return GrantResult{}, true, err
	}
	baseReserved, err := checkedAggregateAdd(reservedWithoutCurrent, baseReservation, "memory reservation")
	if err != nil {
		return GrantResult{}, true, err
	}
	baseView := cloneReservation(r)
	baseView.ReservationMemory = baseReservation
	if err := s.validateAggregateReplacementLocked([]*Reservation{r}, &baseView); err != nil {
		return GrantResult{}, true, err
	}
	zone := s.memoryZoneLocked()
	decision := GrantDecision{GrantedDelta: reused}
	remaining := requested - reused
	if remaining == 0 {
		s.clearDemandLocked("grow:" + r.SandboxID)
		if err := s.replaceReservationMemoryLocked(r, baseReservation); err != nil {
			return GrantResult{}, true, err
		}
		return GrantResult{Reservation: cloneReservation(r), Decision: decision, Zone: zone}, true, nil
	}
	pool := s.AllocatablePool.MemoryBytes
	headroom := uint64(0)
	if pool > baseReserved {
		headroom = pool - baseReserved
	}
	if urgency != UrgencyHigh {
		emerg := scaleUint64Floor(pool, s.Wm.EmergencyFactor)
		if baseReserved <= pool && emerg <= pool-baseReserved {
			headroom = pool - baseReserved - emerg
		} else {
			headroom = 0
		}
	}
	capRoom := uint64(0)
	if r.Capacity.MemoryBytes > baseReservation {
		capRoom = r.Capacity.MemoryBytes - baseReservation
	}
	key := "grow:" + r.SandboxID
	protected := s.protectedLocked(key)
	if protected >= headroom {
		headroom = 0
	} else {
		headroom -= protected
	}
	headroom = min(headroom, capRoom)
	newGrant := allocator.Grant(token, remaining, headroom, urgency)
	decision.CooldownMs = newGrant.CooldownMs
	finalReservation := baseReservation
	if newGrant.GrantedDelta > 0 {
		next, carry := bits.Add64(baseReservation, newGrant.GrantedDelta, 0)
		if carry != 0 || next > r.Capacity.MemoryBytes {
			// Allocator is bounded by capRoom above. Keep this check local so a
			// future allocator change cannot corrupt node aggregates.
			return GrantResult{}, true, fmt.Errorf("allocator grant overflows reservation capacity")
		}
		totalGranted, carry := bits.Add64(decision.GrantedDelta, newGrant.GrantedDelta, 0)
		if carry != 0 {
			return GrantResult{}, true, fmt.Errorf("granted delta overflow")
		}
		finalReservation = next
		decision.GrantedDelta = totalGranted
	}
	if err := s.replaceReservationMemoryLocked(r, finalReservation); err != nil {
		return GrantResult{}, true, err
	}
	// Progress means a Budget that the sandboxer can execute, not a small
	// positive reservation grant or an unrelated successful RPC. Keep its
	// canonical target alignment, relative to Capacity; no guest memory
	// measurement enters node accounting.
	executableBefore, _ := executableMemoryBudget(r.Capacity.MemoryBytes, current)
	_, nextStep := executableMemoryBudget(r.Capacity.MemoryBytes, baseReservation)
	executableAfter, missingStep := executableMemoryBudget(r.Capacity.MemoryBytes, finalReservation)
	minimum := min(remaining, nextStep)
	if allocator.policy.MinGrantStep > 0 {
		minimum = max(minimum, min(remaining, allocator.policy.MinGrantStep))
	}
	if remaining <= capRoom && current <= pool && remaining <= pool-current && headroom < minimum && executableAfter == executableBefore && decision.GrantedDelta < requested {
		protect := min(remaining, missingStep)
		s.failDemandLocked(key, r.SandboxID, r.Token, protect, executableAfter, false, s.pressure.clock())
	} else if decision.GrantedDelta == requested || executableAfter > executableBefore || headroom >= minimum {
		s.clearDemandLocked(key)
	}
	zone = s.memoryZoneLocked()
	return GrantResult{Reservation: cloneReservation(r), Decision: decision, Zone: zone}, true, nil
}

// executableMemoryBudget returns the largest target-representable Budget at
// most reservation, and the additional reservation needed for the next Budget
// (zero at Capacity). Like sandboxer's alignedBudgetAtMostReservation, this
// aligns the balloon target, so Budget has Capacity's MemoryStep remainder.
// Subtraction keeps the calculation safe even at uint64's upper boundary.
func executableMemoryBudget(capacity, reservation uint64) (budget, nextStep uint64) {
	if reservation >= capacity {
		return capacity, 0
	}
	offset := capacity % resource.MemoryStep
	if reservation < offset {
		return 0, offset - reservation
	}
	remainder := (reservation - offset) % resource.MemoryStep
	return reservation - remainder, resource.MemoryStep - remainder
}

func (s *State) Heartbeat(token string, hostMemoryCurrent uint64, now time.Time) (Reservation, bool) {
	if p := s.forToken(token); p != s {
		return p.Heartbeat(token, hostMemoryCurrent, now)
	}
	if now.IsZero() {
		now = time.Now()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.byTokenLocked(token)
	if r == nil {
		return Reservation{}, false
	}
	r.expireCacheReclaim(now)
	r.LastHeartbeatAt = now
	if hostMemoryCurrent > 0 {
		r.LastHostMemoryCurrent, r.LastReportAt = hostMemoryCurrent, now
	}
	return cloneReservation(r), true
}

func (s *State) RecordOOM(token string, count uint64) (Reservation, bool) {
	if p := s.forToken(token); p != s {
		return p.RecordOOM(token, count)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.byTokenLocked(token)
	if r == nil {
		return Reservation{}, false
	}
	r.OOMCount += count
	return cloneReservation(r), true
}

func (s *State) Release(token string) (Reservation, bool, error) {
	p := s.forToken(token)
	p.mu.Lock()
	r := p.byTokenLocked(token)
	var before Reservation
	if r != nil {
		before = cloneReservation(r)
	}
	p.mu.Unlock()
	if resource.ValidClientID(before.ClientID) {
		a, err := s.EndClient(before.ClientID)
		if err == nil && a.Phase != resource.PhaseReleased {
			err = fmt.Errorf("source cleanup pending")
		}
		return before, true, err
	}

	if p := s.forToken(token); p != s {
		r, found, err := p.Release(token)
		if found && err == nil {
			s.pruneBinding(r.SandboxID, p)
		}
		return r, found, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r = s.byTokenLocked(token)
	if r == nil {
		return Reservation{}, false, nil
	}
	out := cloneReservation(r)
	if _, err := s.deleteLocked(r.ClientID); err != nil {
		return Reservation{}, true, err
	}
	return out, true, nil
}

func (s *State) DropConnection(token string, conn net.Conn) (Reservation, bool) {
	if p := s.forToken(token); p != s {
		return p.DropConnection(token, conn)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.byTokenLocked(token)
	if r == nil || r.Conn != conn {
		return Reservation{}, false
	}
	r.Conn = nil
	return cloneReservation(r), true
}

// DropSandboxConnection clears a queued Admit connection before the client has
// had an opportunity to send its new token. SID lookup and the connection
// identity check keep this transition O(1) and prevent an old queue goroutine
// from detaching a replacement session.
func (s *State) DropSandboxConnection(sid string, conn net.Conn) (Reservation, bool) {
	if p := s.forSID(sid); p != s {
		return p.DropSandboxConnection(sid, conn)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.runtimeLocked(sid)
	if r == nil || r.Conn != conn {
		return Reservation{}, false
	}
	r.Conn = nil
	return cloneReservation(r), true
}

func (s *State) SweepSnapshot() []Reservation {
	if s.pools != nil {
		var out []Reservation
		for _, p := range s.pools {
			out = append(out, p.SweepSnapshot()...)
		}
		return out
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Reservation, 0, len(s.byCID))
	for _, r := range s.byCID {
		out = append(out, cloneReservation(r))
	}
	return out
}

func (s *State) MarkStartupExpired(sid, identity string) bool {
	if p := s.forClient(sid, sid); p != s {
		return p.MarkStartupExpired(sid, identity)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.byCID[sid]
	if r == nil || r.identity() != identity {
		return false
	}
	r.StartupExpired = true
	return true
}

func (s *State) RemoveIfIdentity(sid, identity string) (Reservation, bool, error) {
	if resource.ValidClientID(sid) {
		r, ok := s.ClientSnapshot(sid)
		if !ok || r.identity() != identity {
			return Reservation{}, false, nil
		}
		a, err := s.EndClient(sid)
		return r, a.Phase == resource.PhaseReleased, err
	}

	if p := s.forClient(sid, sid); p != s {
		r, found, err := p.RemoveIfIdentity(sid, identity)
		if found && err == nil {
			s.pruneBinding(sid, p)
		}
		return r, found, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.byCID[sid]
	if r == nil || r.identity() != identity {
		return Reservation{}, false, nil
	}
	out := cloneReservation(r)
	if _, err := s.deleteLocked(sid); err != nil {
		return Reservation{}, true, err
	}
	return out, true, nil
}

type SandboxResourceSnapshot struct {
	Capacity          Resources
	CPUAllocatable    uint64
	ReservationMemory uint64
	HostMemoryCurrent uint64
	LastReportAt      time.Time
}

func (s *State) SnapshotSandboxResource(sandboxID string) (SandboxResourceSnapshot, bool) {
	if p := s.forSID(sandboxID); p != s {
		return p.SnapshotSandboxResource(sandboxID)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.runtimeLocked(sandboxID)
	if r == nil {
		return SandboxResourceSnapshot{}, false
	}
	return SandboxResourceSnapshot{
		Capacity: r.Capacity, CPUAllocatable: runtimeCPU(r),
		ReservationMemory: r.ReservationMemory, HostMemoryCurrent: r.LastHostMemoryCurrent,
		LastReportAt: r.LastReportAt,
	}, true
}

func (s *State) ReservationViews() []Reservation {
	if s.pools != nil {
		var out []Reservation
		for _, p := range s.pools {
			out = append(out, p.ReservationViews()...)
		}
		return out
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Reservation, 0, len(s.byCID))
	for _, r := range s.byCID {
		out = append(out, cloneReservation(r))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].SandboxID < out[j].SandboxID })
	return out
}
