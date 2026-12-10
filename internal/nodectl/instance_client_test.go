package nodectl

import (
	"context"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Budget/cache tests use the real matched-instance handshake while retaining
// control over their requested amounts and feature combinations.
type instanceTestClient struct {
	*Client
	t      *testing.T
	server *Server
	leases map[string]*resource.LeaseHandle
	ids    map[string]string
}

func newInstanceTestClient(t *testing.T, s *Server) *instanceTestClient {
	if s.Inventory == nil {
		s.Inventory = &Inventory{ControllerSocket: s.Identity, CgroupScanPaths: []string{filepath.Dir(s.Path)}}
	}
	c := &instanceTestClient{Client: &Client{SocketPath: s.Path}, t: t, server: s, leases: map[string]*resource.LeaseHandle{}, ids: map[string]string{}}
	t.Cleanup(func() {
		c.Close()
		for _, l := range c.leases {
			l.Close()
		}
	})
	return c
}
func (c *instanceTestClient) Admit(p AdmitParams) (*AdmitResult, error) {
	c.t.Helper()
	if p.CapacityCPU == 0 {
		p.CapacityCPU = 1
	}
	if p.FloorCPU == 0 {
		p.FloorCPU = 0.5
	}
	id := c.ids[p.SandboxID]
	if id == "" {
		var err error
		id, err = resource.NewClientID()
		if err != nil {
			return nil, err
		}
		c.ids[p.SandboxID] = id
	}
	c.ClientID, c.SandboxID = id, p.SandboxID
	p.ClientFeatures = append(append([]string{}, p.ClientFeatures...), resource.FeatureClientInstances)
	p.CgroupPath = filepath.Join(filepath.Dir(c.SocketPath), id)
	if c.leases[id] == nil {
		identity, err := resource.IdentifyProcess(os.Getpid())
		if err != nil {
			return nil, err
		}
		l, err := resource.CreateLease(resource.Lease{Version: resource.InstanceLeaseVersion, ClientID: id, Role: resource.RoleRuntime, Process: identity, SandboxID: p.SandboxID, PID: os.Getpid(), ControllerSocket: c.server.Identity, CgroupPath: p.CgroupPath, CapacityMemory: p.CapacityMemoryBytes, CapacityCPUMilli: cpuMilliCeil(float64(p.CapacityCPU)), FloorMemory: p.FloorMemoryBytes, FloorCPUMilli: cpuMilliCeil(p.FloorCPU), StartupMemory: p.StartupBudgetMemory, ClientFeatures: p.ClientFeatures})
		if err != nil {
			return nil, err
		}
		c.leases[id] = l
	}
	return c.Client.Admit(p)
}
func (c *instanceTestClient) Release(reason string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return c.Client.ReleaseInstance(ctx, reason)
}
