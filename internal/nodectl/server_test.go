package nodectl

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/orchestrator/internal/unixcred"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

// startTestServer spins up a controller daemon backed by a tmpdir UDS.
func startTestServer(t *testing.T, physMem uint64) (*Server, *instanceTestClient, func()) {
	t.Helper()
	dir := shortTestDir(t)
	sock := filepath.Join(dir, "ctl.sock")

	state := NewState(physMem, 8000, 1<<30, 1500, Watermarks{
		OperationalMarginFactor: 0.10,
		HighFactor:              0.85,
		LowFactor:               0.70,
		EmergencyFactor:         0.05,
		StartupFactor:           0.50,
	})
	admission := NewAdmissionController(AdmissionPolicy{
		Rate:          100,
		Burst:         100,
		StartupTTL:    5 * time.Minute,
		QueueTTL:      60 * time.Second,
		QueueMaxDepth: 256,
	})
	admission.SetWiring(state, nil,
		func(p *PendingAdmit) (*Message, error) { return nil, nil })
	allocator := NewAllocator(AllocatorPolicy{
		MemoryGrantPerSecBytes: 1 << 30, // 1 GiB/s for tests
		MinGrantStep:           1 << 20,
		MaxGrantStep:           1 << 30,
	})
	srv := &Server{
		Path:      sock,
		State:     state,
		Admission: admission,
		Allocator: allocator,
		Inventory: &Inventory{ControllerSocket: sock, CgroupScanPaths: []string{dir}},
		Logf:      t.Logf,
	}
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	srvDone := make(chan struct{})
	go func() {
		_ = srv.Serve(ctx)
		close(srvDone)
	}()

	c := newInstanceTestClient(t, srv)
	if err := c.Connect(); err != nil {
		cancel()
		t.Fatal(err)
	}

	cleanup := func() {
		_ = c.Close()
		cancel()
		<-srvDone
	}
	return srv, c, cleanup
}

func TestFeatureAdmitDoesNotOpenLifecycleLease(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "cgroups")
	state := makeState(8<<30, 0)
	state.Wm.StartupFactor = .5
	srv := &Server{
		State: state, Inventory: &Inventory{
			ControllerSocket: filepath.Join(dir, "missing-controller.sock"),
			CgroupScanPaths:  []string{root},
		},
		Admission: NewAdmissionController(AdmissionPolicy{}),
		Allocator: NewAllocator(AllocatorPolicy{}), Logf: t.Logf,
	}
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	token := ""
	resp, err := srv.buildAdmitOK(server, 4242, &Message{
		Type: TypeAdmit, SandboxID: "no-lease-read",
		CapacityMemoryBytes: 1 << 30, CapacityCPU: 1,
		FloorMemoryBytes: 128 << 20, FloorCPU: .5,
		StartupBudgetMemory: 256 << 20,
		CgroupPath:          filepath.Join(root, "target"),
		ClientFeatures:      []string{FeatureStateSyncV1},
	}, &token)
	if err != nil {
		t.Fatalf("feature Admit consulted absent lease: %v", err)
	}
	if resp.Status != StatusAdmitted || token == "" {
		t.Fatalf("Admit response = %+v token=%q", resp, token)
	}
}

func TestRecoveredAdmitReplayBypassesNewConsumerGates(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "cgroups")
	cgroup := filepath.Join(root, "recovering")
	state := makeState(530<<20, 0)
	features := []string{FeatureStateSyncV1}
	if err := state.InstallProvisional(ProvisionalSpec{
		SandboxID: "recovering", PeerPID: 4242, CgroupPath: cgroup,
		Capacity:              Resources{MemoryBytes: 512 << 20, CPUMilli: 1000},
		ConfiguredAllocatable: Resources{MemoryBytes: 128 << 20, CPUMilli: 500},
		ReservationMemory:     512 << 20, InitialBudget: 512 << 20,
		RecoverySource: RecoveryLease, RecoveryKey: "lease:recovering", ClientFeatures: features,
	}); err != nil {
		t.Fatal(err)
	}
	admission := NewAdmissionController(AdmissionPolicy{Rate: 1, Burst: 1})
	admission.state = state
	admission.SetDrained(true)
	srv := &Server{
		State: state, Admission: admission, Logf: t.Logf,
		Inventory: &Inventory{ControllerSocket: filepath.Join(dir, "controller.sock"), CgroupScanPaths: []string{root}},
	}
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	token := ""
	resp := srv.handleAdmit(server, 4242, &Message{
		Type: TypeAdmit, SandboxID: "recovering", CgroupPath: cgroup,
		CapacityMemoryBytes: 512 << 20, CapacityCPU: 1,
		FloorMemoryBytes: 128 << 20, FloorCPU: .5,
		StartupBudgetMemory: 256 << 20, ClientFeatures: features,
	}, &token)
	if resp == nil || resp.Status != StatusAdmitted || token == "" {
		t.Fatalf("replayed Admit = %+v token=%q", resp, token)
	}
	snapshot := state.ResourceSnapshot()
	if snapshot.ReservationCount != 1 || snapshot.ProvisionalCount != 0 || snapshot.Reserved.MemoryBytes != 256<<20 {
		t.Fatalf("replayed Admit snapshot = %+v", snapshot)
	}
	select {
	case <-admission.wakeCh:
	default:
		t.Fatal("provisional replacement did not wake resource-blocked admission")
	}
}

func TestAdmitSpecRoundsPositiveCPUFloorUp(t *testing.T) {
	spec := admitSpecFromRequest(nil, 1, &Message{
		SandboxID: "sub-millicore", CapacityMemoryBytes: 512 << 20, CapacityCPU: 1,
		FloorMemoryBytes: 128 << 20, FloorCPU: 0.0005, StartupBudgetMemory: 256 << 20,
	})
	if spec.ConfiguredAllocatable.CPUMilli != 1 {
		t.Fatalf("Admit allocatable CPU = %d millicores, want 1", spec.ConfiguredAllocatable.CPUMilli)
	}
}

// Race check: concurrent admission reads and writes shared reservation state.
func TestRaceConcurrentAdmitCheckAndInsertCannotOversubscribePool(t *testing.T) {
	state := NewState(1<<30, 8000, 0, 0, Watermarks{
		HighFactor: .85, LowFactor: .7, EmergencyFactor: .05, StartupFactor: 1,
	})
	admission := NewAdmissionController(AdmissionPolicy{
		Rate: 100, Burst: 100, QueueTTL: time.Second, QueueMaxDepth: 4,
	})
	admission.SetWiring(state, nil, func(*PendingAdmit) (*Message, error) { return nil, nil })
	srv := &Server{State: state, Admission: admission, Logf: t.Logf}

	firstChecked := make(chan struct{})
	releaseFirst := make(chan struct{})
	var checked int32
	srv.phaseHook = func(phase string) {
		if phase != "admit_checked" {
			return
		}
		if atomic.AddInt32(&checked, 1) == 1 {
			close(firstChecked)
			<-releaseFirst
		}
	}

	type result struct{ response *Message }
	request := func(sid string, conn net.Conn, done chan<- result) {
		token := ""
		done <- result{response: srv.handleAdmit(conn, 4242, &Message{
			Type: TypeAdmit, SandboxID: sid,
			CapacityMemoryBytes: 700 << 20, CapacityCPU: 1,
			FloorMemoryBytes: 128 << 20, FloorCPU: .5,
			StartupBudgetMemory: 600 << 20,
		}, &token)}
	}
	firstClient, firstServer := net.Pipe()
	secondClient, secondServer := net.Pipe()
	defer firstClient.Close()
	defer firstServer.Close()
	defer secondClient.Close()
	defer secondServer.Close()
	firstDone, secondDone := make(chan result, 1), make(chan result, 1)
	go request("first", firstServer, firstDone)
	<-firstChecked
	go request("second", secondServer, secondDone)

	select {
	case <-secondDone:
		close(releaseFirst)
		<-firstDone
		t.Fatal("second Admit passed the check/insert serialization boundary")
	case <-time.After(20 * time.Millisecond):
	}
	close(releaseFirst)
	firstResult := <-firstDone
	secondResult := <-secondDone
	if firstResult.response == nil || firstResult.response.Status != StatusAdmitted {
		t.Fatalf("first Admit = %+v", firstResult.response)
	}
	if secondResult.response != nil {
		t.Fatalf("second Admit = %+v, want queued", secondResult.response)
	}
	snapshot := state.ResourceSnapshot()
	if snapshot.ReservationCount != 1 || snapshot.Reserved.MemoryBytes != 600<<20 {
		t.Fatalf("concurrent Admit oversubscribed state: %+v", snapshot)
	}
}

// Race check: admission and budget growth share the same accounting state.
func TestRaceConcurrentAdmitAndBudgetGrowCannotOversubscribePool(t *testing.T) {
	state := NewState(1<<30, 8000, 0, 0, Watermarks{
		HighFactor: .85, LowFactor: .7, EmergencyFactor: .05, StartupFactor: 1,
	})
	installReservationForTest(t, state, Reservation{
		Token: "existing-token", SandboxID: "existing",
		Capacity: Resources{MemoryBytes: 800 << 20}, ConfiguredAllocatable: Resources{MemoryBytes: 128 << 20},
		ReservationMemory: 300 << 20, Stage: StageSettled,
	})
	admission := NewAdmissionController(AdmissionPolicy{
		Rate: 100, Burst: 100, QueueTTL: time.Second, QueueMaxDepth: 4,
	})
	admission.SetWiring(state, nil, func(*PendingAdmit) (*Message, error) { return nil, nil })
	srv := &Server{
		State: state, Admission: admission,
		Allocator: NewAllocator(AllocatorPolicy{
			MemoryGrantPerSecBytes: 1 << 30, MinGrantStep: 1 << 20, MaxGrantStep: 1 << 30,
		}),
		Logf: t.Logf,
	}

	admitChecked := make(chan struct{})
	releaseAdmit := make(chan struct{})
	srv.phaseHook = func(phase string) {
		if phase == "admit_checked" {
			close(admitChecked)
			<-releaseAdmit
		}
	}
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	token := ""
	admitDone := make(chan *Message, 1)
	go func() {
		admitDone <- srv.handleAdmit(server, 4242, &Message{
			Type: TypeAdmit, SandboxID: "new", CapacityMemoryBytes: 700 << 20, CapacityCPU: 1,
			FloorMemoryBytes: 128 << 20, FloorCPU: .5, StartupBudgetMemory: 600 << 20,
		}, &token)
	}()
	<-admitChecked

	growDone := make(chan *Message, 1)
	go func() {
		growDone <- srv.handleRequestBudget(&Message{
			CurrentAlloc: 300 << 20, RequestedDelta: 400 << 20, Urgency: UrgencyNormal,
		}, "existing-token")
	}()
	select {
	case response := <-growDone:
		close(releaseAdmit)
		<-admitDone
		t.Fatalf("Budget grow crossed Admit check/insert boundary: %+v", response)
	case <-time.After(20 * time.Millisecond):
	}
	close(releaseAdmit)
	if response := <-admitDone; response == nil || response.Status != StatusAdmitted {
		t.Fatalf("Admit response = %+v", response)
	}
	response := <-growDone
	wantGrant := state.AllocatablePool.MemoryBytes - scaleUint64Floor(state.AllocatablePool.MemoryBytes, state.Wm.EmergencyFactor) - (900 << 20)
	if response.Type != TypeBudgetResponse || response.GrantedDelta != wantGrant || response.NewAllocatable != (300<<20)+wantGrant {
		t.Fatalf("post-Admit grow response = %+v", response)
	}
	if snapshot := state.ResourceSnapshot(); snapshot.Reserved.MemoryBytes != (900<<20)+wantGrant ||
		snapshot.Reserved.MemoryBytes > snapshot.AllocatablePool.MemoryBytes {
		t.Fatalf("Admit/grow oversubscribed state: %+v", snapshot)
	}
}

func TestQueuedAdmitDisconnectBeforeFirstTokenRequestClearsConnection(t *testing.T) {
	dir := shortTestDir(t)
	state := NewState(8<<30, 8000, 0, 0, Watermarks{
		HighFactor: .85, LowFactor: .7, EmergencyFactor: .05, StartupFactor: .5,
	})
	installReservationForTest(t, state, Reservation{
		Token: "filler-token", SandboxID: "filler",
		Capacity:              Resources{MemoryBytes: 4 << 30, CPUMilli: 1000},
		ConfiguredAllocatable: Resources{MemoryBytes: 128 << 20, CPUMilli: 500},
		ReservationMemory:     128 << 20, InitialBudget: 4 << 30,
		Stage: StageAdmitted, StageEnteredAt: time.Now(), LastHeartbeatAt: time.Now(),
	})
	admission := NewAdmissionController(AdmissionPolicy{
		Rate: 100, Burst: 100, QueueTTL: time.Minute, QueueMaxDepth: 4,
	})
	srv := &Server{
		Path: filepath.Join(dir, "controller.sock"), State: state, Admission: admission,
		Allocator: NewAllocator(AllocatorPolicy{}), Logf: t.Logf,
	}
	admission.SetWiring(state, nil, srv.BuildAdmitOKFromQueue)
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}
	admission.Run()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = srv.Serve(ctx)
		close(done)
	}()
	defer func() {
		cancel()
		<-done
		admission.Stop()
	}()

	client := newInstanceTestClient(t, srv)
	if err := client.Connect(); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		res, err := client.Admit(AdmitParams{
			SandboxID: "queued", CapacityMemoryBytes: 512 << 20, CapacityCPU: 1,
			FloorMemoryBytes: 128 << 20, FloorCPU: .5, StartupBudgetMemory: 256 << 20,
		})
		if err == nil && res.Status != StatusAdmitted {
			err = fmt.Errorf("queued Admit status=%s msg=%s", res.Status, res.Msg)
		}
		result <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	for admission.QueueDepth() != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if admission.QueueDepth() != 1 {
		t.Fatal("Admit did not enter queue")
	}
	if _, found, err := state.Release("filler-token"); err != nil || !found {
		t.Fatal("failed to release startup-pool filler")
	}
	admission.PushWake()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if got := reservationForTest(t, state, "queued"); got.Conn == nil {
			return
		}
		time.Sleep(time.Millisecond)
	}
	if got := reservationForTest(t, state, "queued"); got.Conn != nil {
		t.Fatal("queued Admit EOF retained a closed connection as liveness evidence")
	}
}

// A queued Admit may outlive the client's transport deadline. Exercise the
// complete saved-source reconnect path with Unix sockets, driving queue work
// explicitly so no 30-second sleep or scheduler race chooses the old ACK.
func TestQueuedSavedAdmitReconnectPreservesReservation(t *testing.T) {
	dir := shortTestDir(t)
	const (
		sid          = "queued-saved"
		runID        = "sr-queued-saved"
		cacheRunID   = "00112233445566778899aabbccddeeff"
		budget       = uint64(640 << 20)
		initialCache = uint64(4 << 20)
		maxCache     = uint64(64 << 20)
	)
	state := NewState(1<<30, 2000, 0, 0, Watermarks{
		HighFactor: .85, LowFactor: .7, EmergencyFactor: .05, StartupFactor: .4,
	})
	state.CachePoolCapacity = 128 << 20
	installReservationForTest(t, state, Reservation{
		Token: "donor-token", SandboxID: "donor",
		Capacity:              Resources{MemoryBytes: 1 << 30, CPUMilli: 1000},
		ConfiguredAllocatable: Resources{MemoryBytes: 64 << 20, CPUMilli: 1000},
		ReservationMemory:     600 << 20, Stage: StageSettled,
	})
	admission := NewAdmissionController(AdmissionPolicy{
		Rate: 100, Burst: 100, QueueTTL: 180 * time.Second, QueueMaxDepth: 4,
	})
	var version atomic.Uint64
	version.Store(1)
	admission.LookupLaunch = func(gotSID string, peerPID int) (LaunchAdmission, error) {
		if gotSID != sid || peerPID != os.Getpid() {
			return LaunchAdmission{}, fmt.Errorf("unexpected launch identity: %s pid=%d", gotSID, peerPID)
		}
		return LaunchAdmission{
			Identity:  fmt.Sprintf("%s:%d", runID, version.Load()),
			Operation: OperationResume, SavedSource: true, Accepted: true,
		}, nil
	}
	socket := filepath.Join(dir, "controller.sock")
	cgroupRoot := filepath.Join(dir, "cgroups")
	cid, err := resource.NewClientID()
	if err != nil {
		t.Fatal(err)
	}
	srv := &Server{Path: socket, Identity: socket,
		State: state, Admission: admission, Allocator: NewAllocator(AllocatorPolicy{}), Logf: t.Logf,
		Inventory: &Inventory{ControllerSocket: socket, CgroupScanPaths: []string{cgroupRoot}},
	}
	admission.SetWiring(state, nil, srv.BuildAdmitOKFromQueue)
	// The worker is deliberately not started: each processQueue below names
	// an ordering that can occur when the client deadline precedes QueueTTL.
	t.Cleanup(admission.drainQueueOnStop)
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	waitDone := func(done <-chan struct{}) {
		t.Helper()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("connection handler did not observe EOF")
		}
	}
	connect := func() (net.Conn, net.Conn, <-chan struct{}) {
		t.Helper()
		client, err := net.DialTimeout("unix", socket, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		server, err := listener.Accept()
		if err != nil {
			_ = client.Close()
			t.Fatal(err)
		}
		peerPID, err := unixcred.PeerPID(server.(*net.UnixConn))
		if err != nil {
			_ = client.Close()
			_ = server.Close()
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			srv.serveConn(context.Background(), server, peerPID)
			close(done)
		}()
		t.Cleanup(func() {
			_ = client.Close()
			waitDone(done)
		})
		return client, server, done
	}
	waitQueued := func(want int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for admission.QueueDepth() != want && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if got := admission.QueueDepth(); got != want {
			t.Fatalf("queue depth=%d, want %d", got, want)
		}
	}
	write := func(conn net.Conn, message *Message) {
		t.Helper()
		if err := conn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatal(err)
		}
		message.ClientID, message.SandboxID = cid, sid
		if err := WriteMessage(conn, message); err != nil {
			t.Fatal(err)
		}
	}
	read := func(conn net.Conn) *Message {
		t.Helper()
		if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatal(err)
		}
		message, err := ReadMessage(conn)
		if err != nil {
			t.Fatal(err)
		}
		return message
	}
	expire := func(conn net.Conn, done <-chan struct{}) {
		t.Helper()
		if err := conn.SetReadDeadline(time.Now()); err != nil {
			t.Fatal(err)
		}
		_, err := ReadMessage(conn)
		if timeout, ok := err.(net.Error); !ok || !timeout.Timeout() {
			t.Fatalf("queued transport expiry=%v, want timeout without an Admit response", err)
		}
		_ = conn.Close()
		waitDone(done)
	}
	request := &Message{
		Type: TypeAdmit, SandboxID: sid, CgroupPath: filepath.Join(cgroupRoot, sid),
		CapacityMemoryBytes: 1 << 30, CapacityCPU: 1,
		FloorMemoryBytes: 64 << 20, FloorCPU: 1, StartupBudgetMemory: 256 << 20,
		AllocatableAtSnapshot: budget, CacheMaximum: maxCache, CacheInitial: initialCache,
		ClientFeatures: []string{
			resource.FeatureClientInstances, FeatureStateSyncV1, FeatureCacheBudgetV1, resource.CacheMaximumFeature(maxCache),
			resource.FeatureCacheReclaimV1, resource.CacheReclaimRunFeature(cacheRunID),
		},
		CacheReclaim: &resource.CacheReclaimState{RunID: cacheRunID, Current: initialCache},
	}

	identity, err := resource.IdentifyProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	lease, err := resource.CreateLease(resource.Lease{Version: resource.InstanceLeaseVersion, ClientID: cid, Role: resource.RoleRuntime, Process: identity, SandboxID: sid, PID: os.Getpid(), ControllerSocket: socket, CgroupPath: request.CgroupPath, CapacityMemory: request.CapacityMemoryBytes, CapacityCPUMilli: 1000, FloorMemory: request.FloorMemoryBytes, FloorCPUMilli: 1000, StartupMemory: request.StartupBudgetMemory, ClientFeatures: request.ClientFeatures})
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	if err := state.SetAccountDirectory(socket + ".accounts"); err != nil {
		t.Fatal(err)
	}
	first, firstServer, firstDone := connect()
	write(first, request)
	waitQueued(1)
	expire(first, firstDone)
	// EOF leaves this queued launch waiting; it has no reservation to release.
	waitQueued(1)
	second, secondServer, secondDone := connect()
	write(second, request)
	waitQueued(2)
	if _, found, err := state.Release("donor-token"); err != nil || !found {
		t.Fatalf("release donor: found=%v err=%v", found, err)
	}
	admission.processQueue()
	waitQueued(1)
	old := reservationForTest(t, state, sid)
	if old.Conn != nil || old.Stage != StageAdmitted {
		t.Fatalf("lost queued ACK did not retain a disconnected admitted reservation: %+v", old)
	}
	checkCharge := func(startup uint64) {
		t.Helper()
		got := state.ResourceSnapshot()
		if got.ReservationCount != 1 || got.Reserved.MemoryBytes != budget ||
			got.Reserved.CPUMilli != 1000 || got.CacheAllocated != initialCache ||
			got.StartupInFlight != startup || got.ProvisionalCount != 0 || got.UnknownCount != 0 {
			t.Fatalf("reconnect changed the exact resource charge: %+v", got)
		}
	}
	checkCharge(budget)
	// The second queued request cannot reserve the same budget twice. Its
	// next connection must take the synchronous ACK-lost replay path.
	expire(second, secondDone)
	third, thirdServer, _ := connect()
	write(third, request)
	reply := read(third)
	if reply.Type != TypeAdmitResponse || reply.Status != StatusAdmitted ||
		reply.Token == "" || reply.Token == old.Token || reply.GrantedInitialAlloc != budget ||
		reply.GrantedInitialCache != initialCache {
		t.Fatalf("saved-source replay=%+v", reply)
	}
	checkCharge(budget)
	if got := reservationForTest(t, state, sid); got.Conn != thirdServer || !got.CacheCoordinated {
		t.Fatalf("replay lost the live connection or cache owner: %+v", got)
	}
	state.mu.Lock()
	exclusive := state.pressure.exclusive
	state.mu.Unlock()
	if exclusive != sid {
		t.Fatalf("replay lost the saved-source startup lane: %q", exclusive)
	}
	// Late EOF callbacks and the still-queued old attempt must not clear the
	// live successor's connection, token or accounting.
	srv.handleQueuedConnDrop(sid, firstServer)
	srv.handleQueuedConnDrop(sid, secondServer)
	admission.processQueue()
	waitQueued(1)
	write(third, &Message{Type: TypeSettled, Token: reply.Token})
	if settled := read(third); settled.Type != TypeAck {
		t.Fatalf("live successor could not settle: %+v", settled)
	}
	checkCharge(0)
	// CommitPreparedRunning advances PressureVersion for this same RunID.
	// Rechecking that identity retires its stale queue entry and demand.
	version.Add(1)
	admission.processQueue()
	waitQueued(0)
	if got := reservationForTest(t, state, sid); got.Conn != thirdServer || got.Token != reply.Token {
		t.Fatalf("retiring the old queue entry changed the live successor: %+v", got)
	}
	if demands := state.PressureSnapshot().Demands; len(demands) != 0 {
		t.Fatalf("retired queued launch retained executable demand: %+v", demands)
	}
	write(third, &Message{Type: TypeHeartbeat, Token: reply.Token})
	if heartbeat := read(third); heartbeat.Type != TypeAck {
		t.Fatalf("old queue cleanup closed the live successor: %+v", heartbeat)
	}
	checkCharge(0)
	write(third, &Message{Type: TypeRelease, Token: reply.Token, Reason: "test-complete"})
	if released := read(third); released.Type != TypeAck {
		t.Fatalf("release replayed reservation: %+v", released)
	}
	if got := state.ResourceSnapshot(); got.ReservationCount != 0 || got.Reserved.MemoryBytes != 0 ||
		got.Reserved.CPUMilli != 0 || got.CacheAllocated != 0 || got.StartupInFlight != 0 {
		t.Fatalf("replayed lifecycle did not release its exact charge: %+v", got)
	}
}

func TestServer_AdmitSettledRelease(t *testing.T) {
	srv, c, cleanup := startTestServer(t, 8<<30)
	defer cleanup()

	res, err := c.Admit(AdmitParams{
		SandboxID:           "sb-1",
		CapacityMemoryBytes: 1 << 30,
		CapacityCPU:         1,
		FloorMemoryBytes:    128 << 20,
		FloorCPU:            0.5,
		StartupBudgetMemory: 256 << 20,
		CgroupPath:          "/sys/fs/cgroup/sandboxes/sb-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != StatusAdmitted {
		t.Fatalf("status=%s msg=%s, want admitted", res.Status, res.Msg)
	}
	if res.GrantedInitialAlloc != 256<<20 {
		t.Errorf("granted=%d, want 256 MiB", res.GrantedInitialAlloc)
	}
	if res.Token == "" {
		t.Error("token empty")
	}

	if err := c.Settled(120<<20, 0); err != nil {
		t.Fatal(err)
	}
	if snapshot, found := srv.State.SnapshotSandboxResource("sb-1"); !found ||
		snapshot.HostMemoryCurrent != 120<<20 || snapshot.LastReportAt.IsZero() {
		t.Fatalf("settled resource report = %+v found=%v", snapshot, found)
	}
	if got := reservationByTokenForTest(t, srv.State, c.Token()).ReservationMemory; got != 256<<20 {
		t.Fatalf("Settled rewrote reservation to host memory.current=%d, want unchanged %d", got, uint64(256<<20))
	}

	if err := c.Release("normal"); err != nil {
		t.Fatal(err)
	}
	// Token should be cleared.
	if c.Token() != "" {
		t.Errorf("token after release = %q, want empty", c.Token())
	}
}

func TestServer_ColdAndRestoreAdmissionUseExactSelectedBudget(t *testing.T) {
	for _, tc := range []struct {
		name              string
		startup, headroom uint64
		snapshot          uint64
		want              uint64
	}{
		{name: "cold startup below headroom", startup: 128 << 20, headroom: 512 << 20, want: 128 << 20},
		{name: "restore ignores startup and headroom", startup: 768 << 20, headroom: 512 << 20, snapshot: 192 << 20, want: 192 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, c, cleanup := startTestServer(t, 8<<30)
			defer cleanup()
			result, err := c.Admit(AdmitParams{
				SandboxID: tc.name, CapacityMemoryBytes: 1 << 30,
				FloorMemoryBytes: tc.headroom, StartupBudgetMemory: tc.startup,
				AllocatableAtSnapshot: tc.snapshot,
			})
			if err != nil {
				t.Fatal(err)
			}
			if result.Status != StatusAdmitted || result.GrantedInitialAlloc != tc.want {
				t.Fatalf("admission = %+v, want exact initial Budget %d", result, tc.want)
			}
		})
	}
}

func TestServer_RequestBudgetReconcilesAbsoluteBaseline(t *testing.T) {
	srv, c, cleanup := startTestServer(t, 8<<30)
	defer cleanup()
	result, err := c.Admit(AdmitParams{
		SandboxID: "baseline", CapacityMemoryBytes: 1 << 30,
		FloorMemoryBytes: 256 << 20, StartupBudgetMemory: 128 << 20,
	})
	if err != nil || result.Status != StatusAdmitted {
		t.Fatalf("Admit = %+v, %v", result, err)
	}
	if err := c.Settled(900<<20, 0); err != nil {
		t.Fatal(err)
	}
	granted, grown, _, err := c.RequestBudget(128<<20, 64<<20, UrgencyNormal, "grow")
	if err != nil || granted != 64<<20 || grown != 192<<20 {
		t.Fatalf("grow = granted %d reservation %d err %v", granted, grown, err)
	}
	// Discard the coalesced wake from Admit/Settled/grow so the shrink commit
	// below must produce its own admission re-evaluation signal.
	select {
	case <-srv.Admission.wakeCh:
	default:
	}
	granted, shrunk, _, err := c.RequestBudget(128<<20, 0, UrgencyLow, "shrink_commit")
	if err != nil || granted != 0 || shrunk != 128<<20 {
		t.Fatalf("shrink commit = granted %d reservation %d err %v", granted, shrunk, err)
	}
	reservation := reservationForTest(t, srv.State, "baseline")
	if reservation.ReservationMemory != 128<<20 || reservation.Stage != StageSettled {
		t.Fatalf("reconciled reservation = %+v", reservation)
	}
	if snapshot := srv.State.ResourceSnapshot(); snapshot.Reserved.MemoryBytes != 128<<20 {
		t.Fatalf("node aggregate after shrink commit = %d, want %d", snapshot.Reserved.MemoryBytes, uint64(128<<20))
	}
	select {
	case <-srv.Admission.wakeCh:
	default:
		t.Fatal("shrink commit did not wake resource-blocked admission")
	}
	if _, _, _, err := c.RequestBudget(192<<20, 0, UrgencyLow, "invalid_baseline"); err == nil {
		t.Fatal("controller accepted sandbox baseline above its node reservation")
	}
}

func TestServer_RequestBudgetGrowPreservesSettledLifecycle(t *testing.T) {
	srv, c, cleanup := startTestServer(t, 8<<30)
	defer cleanup()

	res, err := c.Admit(AdmitParams{
		SandboxID:           "sb-2",
		CapacityMemoryBytes: 1 << 30,
		FloorMemoryBytes:    128 << 20,
		StartupBudgetMemory: 128 << 20,
	})
	if err != nil || res.Status != StatusAdmitted {
		t.Fatalf("admit failed: %v / %s", err, res.Status)
	}
	if err := c.Settled(120<<20, 0); err != nil {
		t.Fatal(err)
	}
	// Grant 256 MiB more.
	g, newAlloc, _, err := c.RequestBudget(128<<20, 256<<20, UrgencyNormal, "high_event")
	if err != nil {
		t.Fatal(err)
	}
	if g == 0 {
		t.Fatal("expected non-zero grant")
	}
	if newAlloc != 128<<20+g {
		t.Errorf("new_alloc=%d, want 128MiB + granted (%d)", newAlloc, 128<<20+g)
	}

	// Server-side reservation should reflect the new allocatable.
	r := reservationByTokenForTest(t, srv.State, c.Token())
	if r.ReservationMemory != newAlloc {
		t.Errorf("reservation alloc=%v, want %d", r, newAlloc)
	}
	if r.Stage != StageSettled {
		t.Errorf("stage=%s, want settled lifecycle unchanged", r.Stage)
	}
}

func TestServer_RejectInRedZone(t *testing.T) {
	srv, c, cleanup := startTestServer(t, 1<<30)
	defer cleanup()

	// Pre-load reservations totalling > 85% of pool to push into red.
	pool := srv.State.AllocatablePool.MemoryBytes
	installReservationForTest(t, srv.State, Reservation{
		Token: "dummy", SandboxID: "dummy",
		ReservationMemory: uint64(float64(pool) * 0.90),
	})

	res, err := c.Admit(AdmitParams{
		SandboxID:           "sb-r",
		CapacityMemoryBytes: 100 << 20,
		FloorMemoryBytes:    50 << 20,
		StartupBudgetMemory: 50 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != StatusRejected {
		t.Errorf("status=%s, want rejected (red zone)", res.Status)
	}
}

func TestServer_OOMReportAndHeartbeat(t *testing.T) {
	srv, c, cleanup := startTestServer(t, 8<<30)
	defer cleanup()

	res, _ := c.Admit(AdmitParams{
		SandboxID:           "sb-h",
		CapacityMemoryBytes: 256 << 20,
		FloorMemoryBytes:    64 << 20,
		StartupBudgetMemory: 64 << 20,
	})
	if res.Status != StatusAdmitted {
		t.Fatal("admit failed")
	}

	if _, err := c.Heartbeat(50<<20, 1000, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := c.OOMReport(2, 12345, 60<<20); err != nil {
		t.Fatal(err)
	}
	r := reservationByTokenForTest(t, srv.State, c.Token())
	if r.OOMCount != 2 {
		t.Errorf("oom_count = %d, want 2", r.OOMCount)
	}
	snapshot, found := srv.State.SnapshotSandboxResource("sb-h")
	if !found || snapshot.HostMemoryCurrent != 50<<20 || snapshot.LastReportAt.IsZero() {
		t.Fatalf("heartbeat resource report = %+v found=%v", snapshot, found)
	}
}

func TestIdleSweeperRemovesSandboxIndex(t *testing.T) {
	state := NewState(8<<30, 8000, 1<<30, 1000, Watermarks{})
	installReservationForTest(t, state, Reservation{
		Token: "12345678", SandboxID: "expired", Stage: StageCreating,
		StageEnteredAt: time.Now().Add(-time.Hour), LastHeartbeatAt: time.Now(),
	})
	sweeper := &IdleSweeper{
		State: state, Admission: NewAdmissionController(AdmissionPolicy{}),
		Allocator:  NewAllocator(AllocatorPolicy{}),
		StartupTTL: time.Minute, Logf: t.Logf,
	}
	sweeper.sweep()
	if _, found := state.SnapshotSandboxResource("expired"); found {
		t.Fatal("sweeper retained expired SID index entry")
	}
}
